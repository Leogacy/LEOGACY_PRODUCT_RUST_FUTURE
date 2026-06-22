
use crate::{
    controllers::tradebot::Tradebot,
    lib::round_of::{ mult, trunc },
    models::state::AppState,
};
use actix_web::web;
use redis::{ aio::MultiplexedConnection };
use std::collections::HashMap;
use std::time::SystemTime;
use bson::oid::ObjectId;
use once_cell::sync::Lazy;
use tokio::{ runtime::Runtime, sync::RwLock };
// use futures::future::join_all;
use crate::models::perp;
use crate::controllers::PerpOrdRedis::PerpOrdRedis;
use crate::controllers::PerpTradeRedis::PerpTradeRedis;
// use rdkafka::producer::FutureProducer;
use std::thread;
use std::time::Duration;

static CRON_STATE: Lazy<RwLock<HashMap<String, perp::CronState>>> = Lazy::new(||
    RwLock::new(HashMap::new())
);

#[derive(Clone)]
pub struct Matchengine {
    redis_con: MultiplexedConnection,
    // producer: FutureProducer, // Store AppState's producer
    // app_state: web::Data<AppState>,
}

impl From<perp::PerpOrderMarket> for perp::IPerpOrder {
    fn from(market: perp::PerpOrderMarket) -> Self {
        perp::IPerpOrder {
            price: market.price,
            ordID: market.ordID,
            userCode: market.userCode,
            side: market.side,
            time: market.time,
            qty: market.qty,
            ordVal: market.ordVal,
            execQty: market.execQty,
            execOrdVal: market.execOrdVal,
            matching: market.matching,

                        isSL: market.isSL,
            isTP: market.isTP,
                                    action: market.action.clone(),
                            leverage: market.leverage
        }
    }
}

impl From<perp::PerpOrderLimit> for perp::IPerpOrder {
    fn from(limit: perp::PerpOrderLimit) -> Self {
        perp::IPerpOrder {
            price: limit.price,
            ordID: limit.ordID,
            userCode: limit.userCode,
            side: limit.side,
            time: limit.time,
            qty: limit.qty,
            ordVal: limit.ordVal,
            execQty: limit.execQty,
            execOrdVal: limit.execOrdVal,
            matching: limit.matching,

            isSL: limit.isSL,
            isTP: limit.isTP,
                                    action: limit.action.clone(),
                            leverage: limit.leverage
        }
    }
}

impl Matchengine {
    pub async fn new(app_state: web::Data<AppState>) -> Self {
        let redis_client = app_state.redis_client.clone();
        let con = redis_client.get_multiplexed_async_connection().await.unwrap();
        // let producer = app_state.producer.clone();

        Self {
            redis_con: con,
            // producer,
        }
    }

    async fn xxcl_all_market(
        &mut self,
        mut market_o: Vec<perp::PerpOrderMarket>,
        pair: perp::IPair,
        m_side: &str,
        _call_by: &str,
        cron_state: &mut HashMap<String, perp::CronState>
    ) -> Result<(), perp::ConnErr> {
        let mut perp_ord_redis = PerpOrdRedis { redis_con: self.redis_con.clone() };

        while !market_o.is_empty() {
            let mut ord: perp::PerpOrderMarket = market_o.remove(0);

            if ord.matching == true {
                continue;
            }
            // println!("nicccceee");

            ord.matching = true;

            let m_match = perp_ord_redis.is_matching(
                &format!("{}_market_{}", m_side, pair.symbol),
                &perp::IPerpOrder::from(ord.clone())
            ).await;
            if !m_match {
                continue;
            }

            // println!("ord.ordID {}", ord.ordID);
            // print!(" pair.tradeBot.to_string {}", pair.tradeBot.to_string());
            if pair.tradeBot.to_string() == "true" {
                // println!("Mbot entry----");

                match
                    Tradebot::m_bot(
                        &(Tradebot {
                            redis_con: self.redis_con.clone(),
                            // producer: self.producer.clone(),
                        }),
                        ord.clone(),
                        pair.clone(),
                        &format!("{}xxclAllMarket", _call_by)
                    ).await
                {
                    Ok(_) => {
                        // Successfully handled the symbol
                    }
                    Err(e) => {
                        // Handle the error, e.g., log it or take other actions
                        eprintln!("Error handling {:?}", e);
                    }
                }

                if ord.side == perp::ISide::buy {
                    let _: () = perp_ord_redis
                        .hdel(&format!("buy_market_{}", pair.symbol), &ord.ordID).await
                        .unwrap();
                } else {
                    let _: () = perp_ord_redis
                        .hdel(&format!("sell_market_{}", pair.symbol), &ord.ordID).await
                        .unwrap();
                }
            } else {
                // println!("----------cancel order");
                let ord_json: String = serde_json::to_string(&ord).unwrap();
                let set_result = perp_ord_redis
                    .hset(&format!("market_limit_{}", pair.symbol), &ord.ordID, &ord_json).await
                    .unwrap();

                if set_result > 0 {
                    if ord.side == perp::ISide::buy {
                        let _: () = perp_ord_redis
                            .hdel(&format!("buy_market_{}", pair.symbol), &ord.ordID).await
                            .unwrap();
                    } else {
                        let _: () = perp_ord_redis
                            .hdel(&format!("sell_market_{}", pair.symbol), &ord.ordID).await
                            .unwrap();
                    }
                }
            }
        }
        if m_side == "buy" {
            if let Some(state) = cron_state.get_mut(&pair.symbol) {
                state.buy_market = false;
            }
        } else {
            if let Some(state) = cron_state.get_mut(&pair.symbol) {
                state.sell_market = false;
            }
        }
        // println!("cron_state {:?}", cron_state);

        Ok(())
    }

    async fn xxcl_all_limit(
        self,
        mut limit_o: Vec<perp::PerpOrderLimit>,
        pair: perp::IPair,
        cron_state: &mut HashMap<String, perp::CronState>
    ) -> Result<(), perp::ConnErr> {
        if pair.tradeBot.to_string() == "true" {
            while limit_o.len() > 0 {
                let ord: perp::PerpOrderLimit = limit_o.remove(0);

                match
                    Tradebot::l_bot(
                        Tradebot {
                            redis_con: self.redis_con.clone(),
                            // producer: self.producer.clone(),
                        },
                        ord.clone(),
                        pair.clone()
                    ).await
                {
                    Ok(_) => {
                        // Successfully handled the symbol
                    }
                    Err(e) => {
                        // Handle the error, e.g., log it or take other actions
                        eprintln!("Error handling {:?}", e);
                    }
                }
            }
        }
        if let Some(state) = cron_state.get_mut(&pair.symbol) {
            state.limit = false;
        }

        // println!("cron_state 2222{:?}", cron_state[&pair.symbol]);

        Ok(())
    }

    async fn match_engine(self, symbol: &str) -> Result<(), perp::ConnErr> {
        let mut cron_state = CRON_STATE.write().await;
        cron_state.entry(symbol.to_string()).or_insert_with(perp::CronState::default);
        // println!("HIIII---");
        // println!("cron_state {:?}", cron_state);

        // Check conditions
        if let Some(state) = cron_state.get(symbol) {
            if state.buy_market && state.sell_market && state.limit {
                // println!("HIIII");
                return Ok(());
            }
        }
        // println!("cron_stateq {:?}", cron_state);

        let pair_id_g = symbol;
        let mut perp_ord_redis = PerpOrdRedis { redis_con: self.redis_con.clone() };

        let values: Vec<String> = perp_ord_redis.hget_pair(pair_id_g).await.unwrap();
        // println!("values1 -------------{:?}", values);

        if values.get(0).is_none() {
            return Ok(());
        }
        // println!("values {:?}_000000000000000000000000000000000", values);
        // println!("values {}_000000000000000000000000000000000", values[0]);

        // "_id", // 0
        // tikerRoot // 1
        // "baseSymbol", // 2
        // "baseCurId", // 3
        // "baseDecimal", //4
        // "quoteSymbol",// 5
        // "quoteCurId",// 6
        // "quoteDecimal",// 7
        // "minQuantity", // 8
        // "maxQuantity", //9
        // "minOrderValue", //10
        // "maxOrderValue", //11
        // "makerFee", //12
        // "takerFee",//13
        // "markPrice",// 14
        // "askPrice", // 15
        // "bidPrice", // 16
        // "status", // 17

        let symbol_g = values[1].as_str();

        let base_decimals: usize = values[4].parse().unwrap();
        println!("base_decimals {}", base_decimals);       
        let quote_decimals: usize = values[7].parse().unwrap();
        let total: usize = base_decimals + quote_decimals;

        // ["67e69f6850737d93fb566616", "BNBUSDT", "BNB", "67dabd007b3a149decd10d52", "6", "USDT", "67dabd747b3a149decd10d8b", "4", "0.01", "50", "0.01", "0.01", "0.03", "669.5", "669.5", "669.5", "active", "true"]

        //                             "_id", //0
        //                     "tikerRoot", //1
        //                     "baseSymbol",//2
        //                     "baseCurId",//3
        //                     "baseDecimal",//4
        //                     "quoteSymbol",//5
        //                     "quoteCurId"//6
        //                     "quoteDecimal",//7
        //                     "minQuantity",//8
        //                     "maxQuantity",//9
        //                     "minOrderValue",//10
        //                     "makerFee",//11
        //                     "takerFee",//12
        //                     "markPrice",//13
        //                     "askPrice",//14
        //                     "bidPrice",//15
        //                     "status",//16
        //                     "tradeBot"//17

        let pair = perp::IPair {
            symbol: values[1].to_string(),
            baseCoin: values[2].to_string(),
            baseCoinId: values[3].to_string(),
            baseFloatDigit: values[4].to_string().parse().unwrap(),
            quoteCoinId: values[6].to_string(),
            quoteCoin: values[5].to_string(),
            quoteDecimals: values[7].to_string().parse().unwrap(),
            orderValueDecimals: total,
            minOrderQty: values[8].parse().unwrap_or(0.0),
            minOrderValue: values[10].to_string(),
            makerFee: values[11].to_string(),
            takerFee: values[12].to_string(),
            markPrice: values[13].parse().unwrap_or(0.0),
            askPrice: values[14].parse().unwrap_or(0.0),
            bidPrice: values[15].parse().unwrap_or(0.0),
            tradeBot: values[17].parse().unwrap_or(false),
            lastPriceDown: 0.0,
        };
        let mut buy_m: Vec<perp::PerpOrderMarket> = Vec::new();
        let mut sell_m: Vec<perp::PerpOrderMarket> = Vec::new();

        if cron_state[symbol].buy_market == false {
            // println!("Buy market call");

            let buy_m_red: HashMap<String, String> = perp_ord_redis
                .hgetall(&format!("buy_market_{}", symbol_g)).await
                .unwrap_or_default();

            for (_key, buy_m_d) in buy_m_red {
                match serde_json::from_str::<perp::PerpOrderMarket>(&buy_m_d) {
                    Ok(buy_m_obj) => buy_m.push(buy_m_obj),
                    Err(e) => {
                        eprintln!("Failed to deserialize entry: {}. Error: {}", buy_m_d, e);
                    }
                }
            }

            println!("=========buy_m---{:?}", buy_m.len());
            if buy_m.len() > 0 {
                if let Some(state) = cron_state.get_mut(symbol_g) {
                    state.buy_market = true;
                }
                let sell_l_red: HashMap<String, String> = perp_ord_redis
                    .hgetall(&format!("sell_limit_{}", symbol_g)).await
                    .unwrap_or_default();

                let mut sell_l: Vec<perp::PerpOrderLimit> = Vec::new();
                for (_key, sell_l_d) in sell_l_red {
                    match serde_json::from_str::<perp::PerpOrderLimit>(&sell_l_d) {
                        Ok(sell_l_obj) => sell_l.push(sell_l_obj),
                        Err(e) => {
                            eprintln!("Failed to deserialize entry: {}. Error: {}", sell_l_d, e);
                        }
                    }
                }

                if sell_l.len() > 0 {
                    // buy market engine
                    let _ = self
                        .clone()
                        .buy_market_engine(
                            buy_m.clone(),
                            sell_l,
                            pair.clone(),
                            &mut cron_state
                        ).await;
                    // println!("buy market engine");
                } else {
                    // println!("Cancel call buy market engine");
                    let _ = self
                        .clone()
                        .xxcl_all_market(
                            buy_m.clone(),
                            pair.clone(),
                            "buy",
                            "buy_m",
                            &mut cron_state
                        ).await;
                }
            }
        }

        if cron_state[symbol].sell_market == false {
            // println!("sellMarket call");

            let sell_m_red: HashMap<String, String> = perp_ord_redis
                .hgetall(&format!("sell_market_{}", symbol_g)).await
                .unwrap_or_default();

            for (_key, sell_m_d) in sell_m_red {
                match serde_json::from_str::<perp::PerpOrderMarket>(&sell_m_d) {
                    Ok(sell_m_obj) => sell_m.push(sell_m_obj), // Successfully deserialized
                    Err(e) => {
                        // Handle the error, e.g., log it or skip the faulty entry
                        eprintln!("Failed to deserialize entry: {}. Error: {}", sell_m_d, e);
                    }
                }
            }

            if sell_m.len() > 0 {
                if let Some(state) = cron_state.get_mut(symbol_g) {
                    state.sell_market = true;
                }

                let buy_l_red: HashMap<String, String> = perp_ord_redis
                    .hgetall(&format!("buy_limit_{}", symbol_g)).await
                    .unwrap_or_default();

                let mut buy_l: Vec<perp::PerpOrderLimit> = Vec::new();
                for (_key, buy_l_d) in buy_l_red {
                    match serde_json::from_str::<perp::PerpOrderLimit>(&buy_l_d) {
                        Ok(buy_l_obj) => buy_l.push(buy_l_obj), // Successfully deserialized
                        Err(e) => {
                            // Handle the error, e.g., log it or skip the faulty entry
                            eprintln!("Failed to deserialize entry: {}. Error: {}", buy_l_d, e);
                        }
                    }
                }

                if buy_l.len() > 0 {
                    // sell market engine
                    let _ = self
                        .clone()
                        .sell_market_engine(
                            sell_m.clone(),
                            buy_l,
                            pair.clone(),
                            &mut cron_state
                        ).await;
                    // println!("Entry sell market engine");
                } else {
                    // println!("Cancel sell market engine");
                    match
                        self
                            .clone()
                            .xxcl_all_market(
                                sell_m.clone(),
                                pair.clone(),
                                "sell",
                                "sell_m",
                                &mut cron_state
                            ).await
                    {
                        Ok(_) => {
                            // Successfully handled the symbol
                        }
                        Err(e) => {
                            // Handle the error, e.g., log it or take other actions
                            eprintln!("Error handling symbol {:?}", e);
                        }
                    }
                }
            }
        }

        if
            cron_state[symbol].buy_market == false &&
            cron_state[symbol].sell_market == false &&
            cron_state[symbol].limit == false
        {
            // println!("---buy_m.is_empty()--{:?}", buy_m.is_empty());
            // println!("---sell_m.is_empty()--{:?}", sell_m.is_empty());
            if buy_m.is_empty() && sell_m.is_empty() {
                // println!("Buy and sell call");

                let buy_l_red: HashMap<String, String> = perp_ord_redis
                    .hgetall(&format!("buy_limit_{}", symbol_g)).await
                    .unwrap_or_default();

                // println!("----buy_l_red--{:?}", buy_l_red);

                let mut buy_l: Vec<perp::PerpOrderLimit> = Vec::new();
                for (_key, buy_l_d) in buy_l_red {
                    match serde_json::from_str::<perp::PerpOrderLimit>(&buy_l_d) {
                        Ok(buy_l_obj) => buy_l.push(buy_l_obj), // Successfully deserialized
                        Err(e) => {
                            // Handle the error, e.g., log it or skip the faulty entry
                            eprintln!("Failed to deserialize entry: {}. Error: {}", buy_l_d, e);
                        }
                    }
                }
                // println!("----buy_l--{:?}", buy_l);

                if buy_l.len() > 0 {
                    // println!("l-111111");

                    if let Some(state) = cron_state.get_mut(symbol_g) {
                        state.limit = true;
                    }

                    let sell_l_red: HashMap<String, String> = perp_ord_redis
                        .hgetall(&format!("sell_limit_{}", symbol_g)).await
                        .unwrap_or_default();

                    let mut sell_l: Vec<perp::PerpOrderLimit> = Vec::new();
                    for (_key, sell_l_d) in sell_l_red {
                        match serde_json::from_str::<perp::PerpOrderLimit>(&sell_l_d) {
                            Ok(sell_l_obj) => sell_l.push(sell_l_obj), // Successfully deserialized
                            Err(e) => {
                                // Handle the error, e.g., log it or skip the faulty entry
                                eprintln!(
                                    "Failed to deserialize entry: {}. Error: {}",
                                    sell_l_d,
                                    e
                                );
                            }
                        }
                    }
                    // println!("sell_l.lensell_l.lensell_l.len {}", sell_l.len());
                    if sell_l.len() > 0 {
                        // println!("Limit engine call");

                        let _ = self
                            .clone()
                            .limit_engine(
                                buy_l.clone(),
                                sell_l.clone(),
                                pair,
                                &mut cron_state
                            ).await;
                        // limit engine call
                    } else if pair.tradeBot.to_string() == "true" {
                        //cancel limit

                        let _ = self
                            .clone()
                            .xxcl_all_limit(buy_l.clone(), pair.clone(), &mut cron_state).await;
                    }
                } else if pair.tradeBot.to_string() == "true" {
                    let sell_l_red: HashMap<String, String> = perp_ord_redis
                        .hgetall(&format!("sell_limit_{}", symbol_g)).await
                        .unwrap_or_default();

                    let mut sell_l: Vec<perp::PerpOrderLimit> = Vec::new();
                    for (_key, sell_l_d) in sell_l_red {
                        match serde_json::from_str::<perp::PerpOrderLimit>(&sell_l_d) {
                            Ok(sell_l_obj) => sell_l.push(sell_l_obj), // Successfully deserialized
                            Err(e) => {
                                // Handle the error, e.g., log it or skip the faulty entry
                                eprintln!(
                                    "Failed to deserialize entry: {}. Error: {}",
                                    sell_l_d,
                                    e
                                );
                            }
                        }
                    }

                    if sell_l.len() > 0 {
                        //cancel limit

                        if let Some(state) = cron_state.get_mut(symbol_g) {
                            state.limit = true;
                        }

                        match
                            self
                                .clone()
                                .xxcl_all_limit(sell_l.clone(), pair.clone(), &mut cron_state).await
                        {
                            Ok(_) => {
                                // Successfully handled the symbol
                            }
                            Err(e) => {
                                // Handle the error, e.g., log it or take other actions
                                eprintln!("Error handling{:?}", e);
                            }
                        };
                    }
                }
            }
        }

        Ok(())
    }

    async fn sell_market_engine(
        &mut self,
        mut _market_o: Vec<perp::PerpOrderMarket>,
        mut _limit_o: Vec<perp::PerpOrderLimit>,
        _pair: perp::IPair,
        cron_state: &mut HashMap<String, perp::CronState>
    ) -> Result<(), perp::ConnErr> {
        // _limit_o.sort_by(|a, b| {
        //     if a.price != b.price {
        //         b.price.partial_cmp(&a.price).unwrap_or(std::cmp::Ordering::Equal)
        //     } else {
        //         a.time.cmp(&b.time)
        //     }
        // });

        _limit_o.sort_by(|a, b| {
            // 1. Sort by is_priority: false comes before true
            match a.isBotOrder.cmp(&b.isBotOrder) {
                std::cmp::Ordering::Equal => {
                    // 2. Then sort by price descending
                    match b.price.partial_cmp(&a.price).unwrap_or(std::cmp::Ordering::Equal) {
                        std::cmp::Ordering::Equal => {
                            // 3. Then by time ascending
                            a.time.cmp(&b.time)
                        }
                        other => other,
                    }
                }
                other => other,
            }
        });

        let mut perp_ord_redis = PerpOrdRedis { redis_con: self.redis_con.clone() };
        let mut perp_trade_redis = PerpTradeRedis {
            redis_con: self.redis_con.clone(),
            // producer: self.producer.clone(),
        };

        while !_market_o.is_empty() && !_limit_o.is_empty() {
            let market = _market_o
                .get_mut(0)
                .ok_or(perp::ConnErr::ParseError("failed to get".to_string()))?;
            let limit = _limit_o
                .get_mut(0)
                .ok_or(perp::ConnErr::ParseError("failed to get".to_string()))?;

            if market.userCode == limit.userCode {
                _limit_o.remove(0);
            } else {
                if market.matching == true {
                    _market_o.remove(0);
                    continue;
                }
                market.matching = true;
                let m_match = perp_ord_redis.is_matching(
                    &format!("sell_market_{}", _pair.symbol),
                    &perp::IPerpOrder::from((*market).clone())
                ).await;
                if !m_match {
                    _market_o.remove(0);
                    continue;
                }

                let price_range_up = _pair.markPrice + _pair.markPrice * (1.0 / 100.0);
                let price_range_down = _pair.markPrice - _pair.markPrice * (1.0 / 100.0);

                if price_range_up >= limit.price && price_range_down <= limit.price {
                    if limit.matching == true {
                        _limit_o.remove(0);
                        market.matching = false;
                        let market_str = serde_json::to_string(&market).unwrap();
                        perp_ord_redis
                            .hset(
                                &format!("sell_market_{}", _pair.symbol),
                                &market.ordID,
                                &market_str
                            ).await
                            .unwrap();
                        continue;
                    }
                    limit.matching = true;
                    let l_match = perp_ord_redis.is_matching(
                        &format!("buy_limit_{}", _pair.symbol),
                        &perp::IPerpOrder::from((*limit).clone())
                    ).await;
                    if !l_match {
                        _limit_o.remove(0);
                        market.matching = false;
                        let market_str = serde_json::to_string(&market).unwrap();
                        perp_ord_redis
                            .hset(
                                &format!("sell_market_{}", _pair.symbol),
                                &market.ordID,
                                &market_str
                            ).await
                            .unwrap();
                        continue;
                    }

                    let m_qty = market.qty - market.execQty;
                    let l_qty = limit.qty - limit.execQty;
                    let trade_id = ObjectId::new().to_string();
                    let time = SystemTime::now()
                        .duration_since(SystemTime::UNIX_EPOCH)
                        .unwrap()
                        .as_millis();

                    if m_qty >= l_qty {
                        // println!(
                        //     "iffffffffffffffffffffffffff sellMarketEngine {} {}",
                        //     m_qty,
                        //     l_qty
                        // );
                        market.execQty += l_qty;
                        limit.execQty += l_qty;

                        let buy_trade = perp::IPerpTrade {
                            tradeID: trade_id.to_string(),
                            ordID: limit.ordID.clone(),
                            userCode: limit.userCode.clone(),
                            execOrdID: market.ordID.clone(),
                            execUserCode: market.userCode.clone(),
                            price: limit.price,
                            qty: l_qty,
                            side: perp::ISide::buy,
                            isMaker: true,
                            time,
                            trade_type: "limit".to_string(),
                            retrieve: 0.0,

                            isSL: limit.isSL,
                            isTP: limit.isTP,
                            action: limit.action.clone(),
                            leverage: limit.leverage
                        };

                        let buytrade_str = serde_json::to_string(&buy_trade).unwrap();
                        let _: () = perp_trade_redis
                            .hset(
                                &format!(
                                    "{}_{}_{}",
                                    _pair.symbol,
                                    buy_trade.userCode,
                                    buy_trade.ordID
                                ),
                                &buy_trade.tradeID,
                                &buytrade_str
                            ).await
                            .unwrap();

                        let sell_trade = perp::IPerpTrade {
                            tradeID: trade_id.to_string(),
                            ordID: market.ordID.clone(),
                            userCode: market.userCode.clone(),
                            execOrdID: limit.ordID.clone(),
                            execUserCode: limit.userCode.clone(),
                            price: limit.price,
                            qty: l_qty,
                            side: perp::ISide::sell,
                            isMaker: false,
                            time,
                            trade_type: "market".to_string(),
                            retrieve: 0.0,

                            isSL:market.isSL,
                            isTP:market.isTP,
                            action:market.action.clone(),
                            leverage:market.leverage
                        };

                        let selltrade_str = serde_json::to_string(&sell_trade).unwrap();
                        let _: () = perp_trade_redis
                            .hset(
                                &format!(
                                    "{}_{}_{}",
                                    _pair.symbol,
                                    sell_trade.userCode,
                                    sell_trade.ordID
                                ),
                                &sell_trade.tradeID,
                                &selltrade_str
                            ).await
                            .unwrap();
                        if m_qty == l_qty {
                            let _: () = perp_ord_redis
                                .hdel(&format!("sell_market_{}", _pair.symbol), &market.ordID).await
                                .unwrap();
                            _market_o.remove(0);
                        } else {
                            market.matching = false;
                            perp_ord_redis
                                .hset(
                                    &format!("sell_market_{}", _pair.symbol),
                                    &market.ordID,
                                    &serde_json::to_string(&market).unwrap()
                                ).await
                                .unwrap();
                        }

                        let _: () = perp_ord_redis
                            .hdel(&format!("buy_limit_{}", _pair.symbol), &limit.ordID).await
                            .unwrap();
                        _limit_o.remove(0);
                    } else if m_qty < l_qty {
                        // println!("elseeeeeeeeeeeeeeeeeeeeeeeeeeeeeee sellMarketEngine");

                        market.execQty += m_qty;
                        limit.execQty += m_qty;

                        let buy_trade = perp::IPerpTrade {
                            tradeID: trade_id.to_string(),
                            ordID: limit.ordID.clone(),
                            userCode: limit.userCode.clone(),
                            execOrdID: market.ordID.clone(),
                            execUserCode: market.userCode.clone(),
                            price: limit.price,
                            qty: m_qty,
                            side: perp::ISide::buy,
                            isMaker: true,
                            time,
                            trade_type: "limit".to_string(),
                            retrieve: 0.0,

                            isSL:limit.isSL,
                            isTP:limit.isTP,
                            action:limit.action.clone(),
                            leverage:limit.leverage
                        };

                        let buytrade_str = serde_json::to_string(&buy_trade).unwrap();
                        perp_trade_redis
                            .hset(
                                &format!(
                                    "{}_{}_{}",
                                    _pair.symbol,
                                    buy_trade.userCode,
                                    buy_trade.ordID
                                ),
                                &buy_trade.tradeID,
                                &buytrade_str
                            ).await
                            .unwrap();

                        let sell_trade = perp::IPerpTrade {
                            tradeID: trade_id.to_string(),
                            ordID: market.ordID.clone(),
                            userCode: market.userCode.clone(),
                            execOrdID: limit.ordID.clone(),
                            execUserCode: limit.userCode.clone(),
                            price: limit.price,
                            qty: m_qty,
                            side: perp::ISide::sell,
                            isMaker: false,
                            time,
                            trade_type: "market".to_string(),
                            retrieve: 0.0,

                                                        isSL:market.isSL,
                            isTP:market.isTP,
                            action:market.action.clone(),
                            leverage:market.leverage
                        };
                        let selltrade_str = serde_json::to_string(&sell_trade).unwrap();
                        let _: () = perp_trade_redis
                            .hset(
                                &format!(
                                    "{}_{}_{}",
                                    _pair.symbol,
                                    sell_trade.userCode,
                                    sell_trade.ordID
                                ),
                                &sell_trade.tradeID,
                                &selltrade_str
                            ).await
                            .unwrap();

                        let _: () = perp_ord_redis
                            .hdel(&format!("sell_market_{}", _pair.symbol), &market.ordID).await
                            .unwrap();
                        _market_o.remove(0);
                        limit.matching = false;

                        let limit_str = serde_json::to_string(&limit).unwrap();
                        perp_ord_redis
                            .hset(
                                &format!("buy_limit_{}", _pair.symbol),
                                &limit.ordID,
                                &limit_str
                            ).await
                            .unwrap();
                    }
                } else if _pair.tradeBot.to_string() == "true" {
                    //mBot(market, pair, "sellMarketEngine");
                    match
                        Tradebot::m_bot(
                            &(Tradebot {
                                redis_con: self.redis_con.clone(),
                                // producer: self.producer.clone(),
                            }),
                            market.clone(),
                            _pair.clone(),
                            &format!("sell_market_engine")
                        ).await
                    {
                        Ok(_) => {}
                        Err(e) => {
                            eprintln!("Error handling {:?}", e);
                        }
                    }
                    let ord_id = market.ordID.clone();
                    _market_o.remove(0);
                    let _: () = perp_ord_redis
                        .hdel(&format!("sell_market_{}", _pair.symbol), &ord_id).await
                        .unwrap();
                } else {
                    // println!("sell market engine---------");
                    market.matching = false;
                    let ord_id = market.ordID.clone();
                    let market_str = serde_json::to_string(&market).unwrap();
                    _market_o.remove(0);
                    perp_ord_redis
                        .hset(&format!("market_limit_{}", _pair.symbol), &ord_id, &market_str).await
                        .unwrap();
                    let _: () = perp_ord_redis
                        .hdel(&format!("sell_market_{}", _pair.symbol), &ord_id).await
                        .unwrap();
                }
            }
        }

        if !_market_o.is_empty() {
            //await xxclAllMarket(marketO, pair, ISide.sell, "sellMarketEngine");
            let _ = self.clone().xxcl_all_market(
                _market_o.clone(),
                _pair.clone(),
                "sell",
                "sell_market_engine", //Need to discuss(not used)
                cron_state
            ).await;
        } else {
            if let Some(state) = cron_state.get_mut(&_pair.symbol) {
                state.sell_market = false;
            }
        }

        Ok(())
    }

    async fn buy_market_engine(
        &mut self,
        mut _market_o: Vec<perp::PerpOrderMarket>,
        mut _limit_o: Vec<perp::PerpOrderLimit>,
        _pair: perp::IPair,
        cron_state: &mut HashMap<String, perp::CronState>
    ) -> Result<(), perp::ConnErr> {
        // _limit_o.sort_by(|a, b| {
        //     if a.price != b.price {
        //         a.price.partial_cmp(&b.price).unwrap_or(std::cmp::Ordering::Equal)
        //     } else {
        //         a.time.cmp(&b.time)
        //     }
        // });

        _limit_o.sort_by(|a, b| {
            // 1. Sort by is_priority: false comes before true
            match a.isBotOrder.cmp(&b.isBotOrder) {
                std::cmp::Ordering::Equal => {
                    // 2. Then sort by price descending
                    match b.price.partial_cmp(&a.price).unwrap_or(std::cmp::Ordering::Equal) {
                        std::cmp::Ordering::Equal => {
                            // 3. Then by time ascending
                            a.time.cmp(&b.time)
                        }
                        other => other,
                    }
                }
                other => other,
            }
        });

        // println!("{:#?}", _limit_o);

        let mut perp_ord_redis = PerpOrdRedis { redis_con: self.redis_con.clone() };
        let mut perp_trade_redis = PerpTradeRedis {
            redis_con: self.redis_con.clone(),
            // producer: self.producer.clone(),
        };

        while !_market_o.is_empty() && !_limit_o.is_empty() {
            let market = _market_o.get_mut(0).ok_or(perp::ConnErr::ParseError("".to_string()))?;
            let limit = _limit_o.get_mut(0).ok_or(perp::ConnErr::ParseError("".to_string()))?;

            // println!("market: {:#?}", market);

            if market.userCode == limit.userCode {
                _limit_o.remove(0);
            } else {
                if market.matching {
                    _market_o.remove(0);
                    continue;
                }
                market.matching = true;
                let m_match = perp_ord_redis.is_matching(
                    &format!("buy_market_{}", _pair.symbol),
                    &perp::IPerpOrder::from((*market).clone())
                ).await;

                if !m_match {
                    market.matching = false;
                    let market_str = serde_json::to_string(&market).unwrap();
                    perp_ord_redis
                        .hset(
                            &format!("buy_market_{}", _pair.symbol),
                            &market.ordID,
                            &market_str
                        ).await
                        .unwrap();
                    _market_o.remove(0);
                    continue;
                }

                let price_range_up = _pair.markPrice + _pair.markPrice * (1.0 / 100.0);
                let price_range_down = _pair.markPrice - _pair.markPrice * (1.0 / 100.0);
                // println!("price_range_down: {:#?}", price_range_down);
                // println!("price_range_up: {:#?}", price_range_up);
                // println!("limit.price: {:#?}", limit.price);

                if price_range_up >= limit.price && price_range_down <= limit.price {
                    if limit.matching == true {
                        _limit_o.remove(0);
                        market.matching = false;
                        let market_str = serde_json::to_string(&market).unwrap();
                        perp_ord_redis
                            .hset(
                                &format!("buy_market_{}", _pair.symbol),
                                &market.ordID,
                                &market_str
                            ).await
                            .unwrap();
                        continue;
                    }
                    limit.matching = true;
                    let l_match = perp_ord_redis.is_matching(
                        &format!("sell_limit_{}", _pair.symbol),
                        &perp::IPerpOrder::from((*limit).clone())
                    ).await;

                    if !l_match {
                        _limit_o.remove(0);
                        market.matching = false;
                        let market_str = serde_json::to_string(&market).unwrap();
                        perp_ord_redis
                            .hset(
                                &format!("buy_market_{}", _pair.symbol),
                                &market.ordID,
                                &market_str
                            ).await
                            .unwrap();
                        continue;
                    }

                    let ord_val: f64 = market.ordVal.to_string().parse().unwrap();
                    let exec_ord_val: f64 = market.execOrdVal.to_string().parse().unwrap();
                    let m_ord_val = ord_val - exec_ord_val;
                    let l_qty = limit.qty - limit.execQty;
                    let l_ord_val = limit.price * l_qty;
                    let trade_id = ObjectId::new().to_string();
                    let time = SystemTime::now()
                        .duration_since(SystemTime::UNIX_EPOCH)
                        .unwrap()
                        .as_millis();

                    if m_ord_val >= l_ord_val {
                        market.qty += limit.qty;
                        market.execQty += limit.qty;
                        market.execOrdVal += l_ord_val;
                        limit.execQty += limit.qty;

                        let mut buy_trade = perp::IPerpTrade {
                            tradeID: trade_id.to_string(),
                            ordID: market.ordID.clone(),
                            userCode: market.userCode.clone(),
                            execOrdID: limit.ordID.clone(),
                            execUserCode: limit.userCode.clone(),
                            price: limit.price,
                            qty: l_qty,
                            side: perp::ISide::buy,
                            isMaker: false,
                            time,
                            trade_type: "market".to_string(),
                            retrieve: 0.0,

                            isSL:market.isSL,
                            isTP:market.isTP,
                            action:market.action.clone(),
                            leverage:market.leverage
                        };

                        let exec_ord_val: f64 = market.execOrdVal.to_string().parse().unwrap();
                        let ord_val: f64 = market.ordVal.to_string().parse().unwrap();

                        let m_rem_ord_val = trunc(
                            ord_val - exec_ord_val,
                            _pair.orderValueDecimals.to_string().parse().unwrap()
                        );

                        let min_order_value: f64 = _pair.minOrderValue.parse().unwrap();

                        if m_rem_ord_val < min_order_value {
                            buy_trade.retrieve = m_rem_ord_val;
                        }

                        let buytrade_str = serde_json::to_string(&buy_trade).unwrap();
                        perp_trade_redis
                            .hset(
                                &format!(
                                    "{}_{}_{}",
                                    _pair.symbol,
                                    buy_trade.userCode,
                                    buy_trade.ordID
                                ),
                                &buy_trade.tradeID,
                                &buytrade_str
                            ).await
                            .unwrap();
                        let sell_trade = perp::IPerpTrade {
                            tradeID: trade_id.to_string(),
                            ordID: limit.ordID.clone(),
                            userCode: limit.userCode.clone(),
                            execOrdID: market.ordID.clone(),
                            execUserCode: market.userCode.clone(),
                            price: limit.price,
                            qty: l_qty,
                            side: perp::ISide::sell,
                            isMaker: true,
                            time,
                            trade_type: "limit".to_string(), //******Need to discuss******/
                            retrieve: 0.0, //******Need to discuss******/

                                                                                                                            isSL:limit.isSL,
                isTP:limit.isTP,
                action:limit.action.clone(),
                leverage:limit.leverage
                        };
                        let selltrade_str = serde_json::to_string(&sell_trade).unwrap();

                        perp_trade_redis
                            .hset(
                                &format!(
                                    "{}_{}_{}",
                                    _pair.symbol,
                                    sell_trade.userCode,
                                    sell_trade.ordID
                                ),
                                &sell_trade.tradeID,
                                &selltrade_str
                            ).await
                            .unwrap();

                        if m_ord_val == l_ord_val || m_rem_ord_val < min_order_value {
                            let _: () = perp_ord_redis
                                .hdel(&format!("buy_market_{}", _pair.symbol), &market.ordID).await
                                .unwrap();
                            _market_o.remove(0);
                        } else {
                            market.matching = false;
                            perp_ord_redis
                                .hset(
                                    &format!("buy_market_{}", _pair.symbol),
                                    &market.ordID,
                                    &serde_json::to_string(&market).unwrap()
                                ).await
                                .unwrap();
                        }

                        let _: () = perp_ord_redis
                            .hdel(&format!("sell_limit_{}", _pair.symbol), &limit.ordID).await
                            .unwrap();

                        _limit_o.remove(0);
                    } else if m_ord_val < l_ord_val {
                        let mut qty = m_ord_val / limit.price;
                        qty = trunc(qty, _pair.baseFloatDigit);
                        let ord_val = trunc(
                            limit.price * qty,
                            _pair.orderValueDecimals.to_string().parse().unwrap()
                        );

                        if qty > 0.0 && ord_val > 0.0 {
                            market.qty += qty;
                            market.execQty += qty;
                            market.execOrdVal += ord_val;
                            limit.execQty += qty;

                            let mut buy_trade = perp::IPerpTrade {
                                tradeID: trade_id.to_string(),
                                ordID: market.ordID.clone(),
                                userCode: market.userCode.clone(),
                                execOrdID: limit.ordID.clone(),
                                execUserCode: limit.userCode.clone(),
                                price: limit.price,
                                qty,
                                side: perp::ISide::buy,
                                isMaker: false,
                                time,
                                trade_type: "market".to_string(),
                                retrieve: 0.0,

                                isSL:market.isSL,
                                isTP:market.isTP,
                                action:market.action.clone(),
                                leverage:market.leverage
                            };

                            let exec_ord_val: f64 = market.execOrdVal.to_string().parse().unwrap();
                            let ord_val: f64 = market.ordVal.to_string().parse().unwrap();
                            let m_rem_ord_val = trunc(
                                ord_val - exec_ord_val,
                                _pair.orderValueDecimals.to_string().parse().unwrap()
                            );

                            let min_order_value: f64 = _pair.minOrderValue
                                .parse()
                                .expect("Failed to parse string to f64");
                            if m_rem_ord_val < min_order_value {
                                buy_trade.retrieve = m_rem_ord_val;
                            }

                            let buytrade_str = serde_json::to_string(&buy_trade).unwrap();
                            perp_trade_redis
                                .hset(
                                    &format!(
                                        "{}_{}_{}",
                                        _pair.symbol,
                                        buy_trade.userCode,
                                        buy_trade.ordID
                                    ),
                                    &trade_id,
                                    &buytrade_str
                                ).await
                                .unwrap();

                            let sell_trade = perp::IPerpTrade {
                                tradeID: trade_id.to_string(),
                                ordID: limit.ordID.clone(),
                                userCode: limit.userCode.clone(),
                                execOrdID: market.ordID.clone(),
                                execUserCode: market.userCode.clone(),
                                price: limit.price,
                                qty: qty,
                                side: perp::ISide::sell,
                                isMaker: true,
                                time,
                                trade_type: "limit".to_string(),
                                retrieve: 0.0,

                                                                                                isSL:limit.isSL,
                isTP:limit.isTP,
                action:limit.action.clone(),
                leverage:limit.leverage
                            };
                            let sell_trade_str = serde_json::to_string(&sell_trade).unwrap();

                            perp_trade_redis
                                .hset(
                                    &format!(
                                        "{}_{}_{}",
                                        _pair.symbol,
                                        sell_trade.userCode,
                                        sell_trade.ordID
                                    ),
                                    &trade_id,
                                    &sell_trade_str
                                ).await
                                .unwrap();

                            let _: () = perp_ord_redis
                                .hdel(&format!("buy_market_{}", _pair.symbol), &market.ordID).await
                                .unwrap();
                            _market_o.remove(0);

                            limit.matching = false;
                            let limit_str = serde_json::to_string(&limit).unwrap();
                            perp_ord_redis
                                .hset(
                                    &format!("sell_limit_{}", _pair.symbol),
                                    &limit.ordID,
                                    &limit_str
                                ).await
                                .unwrap();
                        }
                    }
                } else if _pair.tradeBot.to_string() == "true" {
                    match
                        Tradebot::m_bot(
                            &(Tradebot {
                                redis_con: self.redis_con.clone(),
                                // producer: self.producer.clone(),
                            }),
                            market.clone(),
                            _pair.clone(),
                            &format!("buy_market_engine")
                        ).await
                    {
                        Ok(_) => {}
                        Err(e) => {
                            eprintln!("Error handling {:?}", e);
                        }
                    }

                    let ord_id = market.ordID.clone();
                    _market_o.remove(0);
                    let _: () = perp_ord_redis
                        .hdel(&format!("buy_market_{}", _pair.symbol), &ord_id).await
                        .unwrap();
                } else {
                    // println!("-----------buy market engine");
                    market.matching = false;
                    let market_str = serde_json::to_string(&market).unwrap();
                    let ord_id = market.ordID.clone();
                    _market_o.remove(0);
                    perp_ord_redis
                        .hset(&format!("market_limit_{}", _pair.symbol), &ord_id, &market_str).await
                        .unwrap();
                    let _: () = perp_ord_redis
                        .hdel(&format!("buy_market_{}", _pair.symbol), &ord_id).await
                        .unwrap();
                }
            }
        }

        if !_market_o.is_empty() {
            let _ = self.clone().xxcl_all_market(
                _market_o.clone(),
                _pair.clone(),
                "buy",
                "buy_market_engine", //Need to discuss(not used)
                cron_state
            ).await;
        } else {
            if let Some(state) = cron_state.get_mut(&_pair.symbol) {
                state.sell_market = false;
            }
        }

        Ok(())
    }

    async fn limit_engine(
        &mut self,
        mut _buy_o: Vec<perp::PerpOrderLimit>,
        mut _sell_o: Vec<perp::PerpOrderLimit>,
        _pair: perp::IPair,
        cron_state: &mut HashMap<String, perp::CronState>
    ) -> Result<(), perp::ConnErr> {
        // _buy_o.sort_by(|a, b| {
        //     if a.price != b.price {
        //         b.price.partial_cmp(&a.price).unwrap_or(std::cmp::Ordering::Equal)
        //     } else {
        //         a.time.cmp(&b.time)
        //     }
        // });

        // _limit_o.sort_by(|a, b| {
        //     if a.price != b.price {
        //         a.price.partial_cmp(&b.price).unwrap_or(std::cmp::Ordering::Equal)
        //     } else {
        //         a.time.cmp(&b.time)
        //     }
        // });

        _buy_o.sort_by(|a, b| {
            // 1. Sort by is_priority: false comes before true
            match a.isBotOrder.cmp(&b.isBotOrder) {
                std::cmp::Ordering::Equal => {
                    // 2. Then sort by price descending
                    match b.price.partial_cmp(&a.price).unwrap_or(std::cmp::Ordering::Equal) {
                        std::cmp::Ordering::Equal => {
                            // 3. Then by time ascending
                            a.time.cmp(&b.time)
                        }
                        other => other,
                    }
                }
                other => other,
            }
        });

        // _sell_o.sort_by(|a, b| {
        //     if a.price != b.price {
        //         a.price.partial_cmp(&b.price).unwrap_or(std::cmp::Ordering::Equal)
        //     } else {
        //         a.time.cmp(&b.time)
        //     }
        // });

        _sell_o.sort_by(|a, b| {
            // 1. Sort by is_priority: false comes before true
            match a.isBotOrder.cmp(&b.isBotOrder) {
                std::cmp::Ordering::Equal => {
                    // 2. Then sort by price descending
                    match a.price.partial_cmp(&b.price).unwrap_or(std::cmp::Ordering::Equal) {
                        std::cmp::Ordering::Equal => {
                            // 3. Then by time ascending
                            a.time.cmp(&b.time)
                        }
                        other => other,
                    }
                }
                other => other,
            }
        });

        let mut perp_ord_redis = PerpOrdRedis { redis_con: self.redis_con.clone() };
        let mut perp_trade_redis = PerpTradeRedis {
            redis_con: self.redis_con.clone(),
            // producer: self.producer.clone(),
        };

        let mut bot_o: Vec<perp::PerpOrderLimit> = Vec::new();
        // println!("Limit 11111 call");
        while !_buy_o.is_empty() && !_sell_o.is_empty() {
            let mut buy = _buy_o[0].clone();
            let mut sell = _sell_o[0].clone();
            // println!("Limit 11111 call--2");
            // println!("Limit buy.price >= sell.price{}----", buy.price >= sell.price);
            if buy.userCode == sell.userCode {
                if buy.price < sell.price {
                    _buy_o.remove(0);
                    _sell_o.remove(0);

                    bot_o.push(buy);
                    bot_o.push(sell);
                } else if buy.price >= sell.price {
                    if _buy_o.len() > _sell_o.len() {
                        bot_o.push(buy);
                        _buy_o.remove(0);
                    } else {
                        bot_o.push(sell);
                        _sell_o.remove(0);
                    }
                }
            } else if buy.price >= sell.price {
                // println!(
                //     "Limit engine call {}----{}-- _pair.markPrice{}",
                //     buy.price,
                //     sell.price,
                //     _pair.markPrice
                // );
                let price_range_down = _pair.markPrice - _pair.markPrice * ((1.0 as f64) / 100.0);

                // println!("price_range_downprice_range_down {}", price_range_down);
                // println!("price_range_down <= buy.price {}", price_range_down <= buy.price);

                if price_range_down <= buy.price {
                    if buy.matching == true {
                        _buy_o.remove(0);
                        continue;
                    }
                    buy.matching = true;

                    let b_match = perp_ord_redis.is_matching(
                        &format!("buy_limit_{}", _pair.symbol),
                        &perp::IPerpOrder::from(buy.clone())
                    ).await;
                    if !b_match {
                        _buy_o.remove(0);
                        continue;
                    }

                    if sell.matching == true {
                        _sell_o.remove(0);
                        buy.matching = false;
                        let buy_str = serde_json::to_string(&buy).unwrap();
                        perp_ord_redis
                            .hset(
                                &format!("buy_limit_{}", _pair.symbol),
                                &buy.ordID,
                                &buy_str
                            ).await
                            .unwrap();
                        continue;
                    }

                    sell.matching = true;
                    let s_match = perp_ord_redis.is_matching(
                        &format!("sell_limit_{}", _pair.symbol),
                        &perp::IPerpOrder::from(sell.clone())
                    ).await;
                    if !s_match {
                        _sell_o.remove(0);
                        buy.matching = false;
                        let buy_str = serde_json::to_string(&buy).unwrap();
                        perp_ord_redis
                            .hset(
                                &format!("buy_limit_{}", _pair.symbol),
                                &buy.ordID,
                                &buy_str
                            ).await
                            .unwrap();

                        continue;
                    }

                    let b_qty = buy.qty - buy.execQty;
                    let s_qty = sell.qty - sell.execQty;
                    let is_buyer_maker = buy.time < sell.time;
                    let mut price = sell.price;
                    if is_buyer_maker {
                        price = buy.price;
                    }
                    let trade_id = ObjectId::new().to_string();
                    let time = SystemTime::now()
                        .duration_since(SystemTime::UNIX_EPOCH)
                        .unwrap()
                        .as_millis();

                    if b_qty >= s_qty {
                        buy.execQty += s_qty;
                        sell.execQty += s_qty;

                        let mut buy_trade = perp::IPerpTrade {
                            tradeID: trade_id.to_string(),
                            ordID: buy.ordID.clone(),
                            userCode: buy.userCode.clone(),
                            execOrdID: sell.ordID.clone(),
                            execUserCode: sell.userCode.clone(),
                            price: price,
                            qty: s_qty,
                            side: perp::ISide::buy,
                            isMaker: is_buyer_maker,
                            time,
                            trade_type: "limit".to_string(),
                            retrieve: 0.0,


                                                                isSL:buy.isSL,
                isTP:buy.isTP,
                action:buy.action.clone(),
                leverage:buy.leverage
                        };

                        let b_ord_val = mult(
                            buy.price,
                            _pair.quoteDecimals,
                            s_qty,
                            _pair.baseFloatDigit
                        );
                        let s_ord_val = mult(
                            sell.price,
                            _pair.quoteDecimals,
                            s_qty,
                            _pair.baseFloatDigit
                        );

                        if is_buyer_maker == false {
                            if b_ord_val > s_ord_val {
                                buy_trade.retrieve = b_ord_val - s_ord_val;
                            }
                        }

                        let buytrade_str = serde_json::to_string(&buy_trade).unwrap();
                        perp_trade_redis
                            .hset(
                                &format!(
                                    "{}_{}_{}",
                                    _pair.symbol,
                                    buy_trade.userCode,
                                    buy_trade.ordID
                                ),
                                &buy_trade.tradeID,
                                &buytrade_str
                            ).await
                            .unwrap();

                        let sell_trade = perp::IPerpTrade {
                            tradeID: trade_id.to_string(),
                            ordID: sell.ordID.clone(),
                            userCode: sell.userCode.clone(),
                            execOrdID: buy.ordID.clone(),
                            execUserCode: buy.userCode.clone(),
                            price: price,
                            qty: s_qty,
                            side: perp::ISide::sell,
                            isMaker: !is_buyer_maker,
                            time,
                            trade_type: "limit".to_string(),
                            retrieve: 0.0,

                                    isSL:sell.isSL,
                isTP:sell.isTP,
                action:sell.action,
                leverage:sell.leverage
                        };

                        let selltrade_str = serde_json::to_string(&sell_trade).unwrap();
                        perp_trade_redis
                            .hset(
                                &format!(
                                    "{}_{}_{}",
                                    _pair.symbol,
                                    sell_trade.userCode,
                                    sell_trade.ordID
                                ),
                                &sell_trade.tradeID,
                                &selltrade_str
                            ).await
                            .unwrap();

                        if b_qty == s_qty {
                            let _: () = perp_ord_redis
                                .hdel(&format!("buy_limit_{}", _pair.symbol), &buy.ordID).await
                                .unwrap();
                            _buy_o.remove(0);
                        } else {
                            buy.matching = false;
                            perp_ord_redis
                                .hset(
                                    &format!("buy_limit_{}", _pair.symbol),
                                    &buy.ordID,
                                    &serde_json::to_string(&buy).unwrap()
                                ).await
                                .unwrap();
                        }
                        let _: () = perp_ord_redis
                            .hdel(&format!("sell_limit_{}", _pair.symbol), &sell.ordID).await
                            .unwrap();
                        _sell_o.remove(0);
                    } else if b_qty < s_qty {
                        buy.execQty += b_qty;
                        sell.execQty += b_qty;

                        let mut buy_trade = perp::IPerpTrade {
                            tradeID: trade_id.to_string(),
                            ordID: buy.ordID.clone(),
                            userCode: buy.userCode.clone(),
                            execOrdID: sell.ordID.clone(),
                            execUserCode: sell.userCode.clone(),
                            price: price,
                            qty: b_qty,
                            side: perp::ISide::buy,
                            isMaker: is_buyer_maker,
                            time,
                            trade_type: "limit".to_string(),
                            retrieve: 0.0,

                                                                isSL:buy.isSL,
                isTP:buy.isTP,
                action:buy.action,
                leverage:buy.leverage
                        };

                        if is_buyer_maker == false {
                            let b_ord_val = mult(
                                buy.price,
                                _pair.quoteDecimals,
                                b_qty,
                                _pair.baseFloatDigit
                            );
                            let s_ord_val = mult(
                                sell.price,
                                _pair.quoteDecimals,
                                b_qty,
                                _pair.baseFloatDigit
                            );
                            if b_ord_val > s_ord_val {
                                buy_trade.retrieve = b_ord_val - s_ord_val;
                            }
                        }

                        let buytrade_str = serde_json::to_string(&buy_trade).unwrap();

                        perp_trade_redis
                            .hset(
                                &format!(
                                    "{}_{}_{}",
                                    _pair.symbol,
                                    buy_trade.userCode,
                                    buy_trade.ordID
                                ),
                                &buy_trade.tradeID,
                                &buytrade_str
                            ).await
                            .unwrap();

                        let sell_trade = perp::IPerpTrade {
                            tradeID: trade_id.to_string(),
                            ordID: sell.ordID.clone(),
                            userCode: sell.userCode.clone(),
                            execOrdID: buy.ordID.clone(),
                            execUserCode: buy.userCode.clone(),
                            price: price,
                            qty: b_qty,
                            side: perp::ISide::sell,
                            isMaker: !is_buyer_maker,
                            time,
                            trade_type: "limit".to_string(),
                            retrieve: 0.0,



                                                                isSL:sell.isSL,
                isTP:sell.isTP,
                action:sell.action.clone(),
                leverage:sell.leverage
                        };

                        let selltrade_str = serde_json::to_string(&sell_trade).unwrap();
                        perp_trade_redis
                            .hset(
                                &format!(
                                    "{}_{}_{}",
                                    _pair.symbol,
                                    sell_trade.userCode,
                                    sell_trade.ordID
                                ),
                                &sell_trade.tradeID,
                                &selltrade_str
                            ).await
                            .unwrap();

                        let _: () = perp_ord_redis
                            .hdel(&format!("buy_limit_{}", _pair.symbol), &buy.ordID).await
                            .unwrap();

                        _sell_o.remove(0);

                        sell.matching = false;
                        let sell_str = serde_json::to_string(&sell).unwrap();
                        perp_ord_redis
                            .hset(
                                &format!("sell_limit_{}", _pair.symbol),
                                &sell.ordID,
                                &sell_str
                            ).await
                            .unwrap();
                    }
                } else {
                    bot_o.push(buy);
                    _buy_o.remove(0);
                }
            } else {
                if _buy_o.len() > _sell_o.len() {
                    bot_o.push(buy);
                    _buy_o.remove(0);
                } else {
                    bot_o.push(sell);
                    _sell_o.remove(0);
                }
            }
        }

        if bot_o.len() > 0 {
            //await xxclAllLimit(botO, pair);
            let _ = self.clone().xxcl_all_limit(bot_o.clone(), _pair.clone(), cron_state).await;
        } else {
            //cronState[pair.symbol].limit = false;
            if let Some(state) = cron_state.get_mut(&_pair.symbol) {
                state.limit = false;
            }
        }

        Ok(())
    }

    pub async fn all_symbol(&mut self) -> Result<(), perp::ConnErr> {
        loop {
            let mut perp_ord_redis = PerpOrdRedis { redis_con: self.redis_con.clone() };
            let symbols: Vec<String> = perp_ord_redis.hkeys("perpetualPairdata").await.unwrap();
            // println!("inside all symbolll");

            let sym_length: usize = symbols.len();
            // println!("-----symbols--{:?}", symbols);

            if sym_length > 0 {
                // Create a vector of tasks to run concurrently
                let mut tasks = Vec::new();

                for symbol in symbols {
                    let m_symbol = symbol.replace("perpPair_", "");
                    //if m_symbol=="BTCUSDT" || m_symbol=="ETHUSDT" {
                    if !m_symbol.is_empty() {
                        // if m_symbol != "67e69f6850737d93fb566616" {
                        //     continue;
                        // }
                        // Clone self if necessary
                        let cloned_self: Matchengine = self.clone();

                        let task = thread::spawn(move || {
                            // Create a new async runtime inside the thread
                            let runtime = Runtime::new().unwrap();

                            // println!("-------m_symbol----{:?}", m_symbol);
                            // if m_symbol == "67e69f6850737d93fb566616" {
                            let _ = runtime.block_on(cloned_self.match_engine(&m_symbol));
                            // }
                            // Run the async function inside the runtime
                            // let _ = runtime.block_on(cloned_self.match_engine(&m_symbol));
                        });

                        tasks.push(task);
                        // }

                    }
                }
                // break;
                // Wait for all threads to complete
                for handle in tasks {
                    if let Err(err) = handle.join() {
                        eprintln!("Thread panicked: {:?}", err);
                    }

                    // let _ = handle.join().unwrap();
                }
                println!("Done multi");
                thread::sleep(Duration::from_secs(1));
                // break;

                // Box::pin(async move {
                //     let _ = self.clone().all_symbol().await;
                // }).await;
            }
        }

        // Ok(())
    }
}
