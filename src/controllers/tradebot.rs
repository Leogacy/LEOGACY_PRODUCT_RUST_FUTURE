use crate::lib::round_of::{ mult, trunc };
// use rdkafka::producer::FutureProducer;
use redis::aio::MultiplexedConnection;
// use uuid::Uuid;
use std::time::SystemTime;
use crate::models::perp;
use bson::oid::ObjectId;

use crate::controllers::PerpOrdRedis::PerpOrdRedis;
use crate::controllers::PerpTradeRedis::PerpTradeRedis;

#[derive(Clone)]
pub struct Tradebot {
    pub redis_con: MultiplexedConnection,
    // pub producer: FutureProducer,
}

impl Tradebot {
    pub async fn m_bot(
        &self,
        order: perp::PerpOrderMarket,
        pair: perp::IPair,
        _call_by: &str
    ) -> Result<(), perp::ConnErr> {
        let mut perp_trade_redis: PerpTradeRedis = PerpTradeRedis {
            redis_con: self.redis_con.clone(),
            // producer:self.producer.clone()
        };

        let mut price: f64 = 0.0;
        let mut qty: f64 = 0.0;
        let mut retrieve: f64 = 0.0;

        // println!("orderorder {:?}", order);
        // println!("pair {:?}", pair);
        // println!("=======order.side == spot::ISide::sell======{}", order.side == spot::ISide::sell);
        if order.side == perp::ISide::buy {
            let exec_ord_val: f64 = order.execOrdVal.to_string().parse().unwrap();
            let ord_val: f64 = order.ordVal.to_string().parse().unwrap();

            let rem_ord_val = ord_val - exec_ord_val;
            price = pair.askPrice;
            qty = trunc(rem_ord_val / price, pair.baseFloatDigit);
            let ord_val = mult(price, pair.quoteDecimals, qty, pair.baseFloatDigit);
            if rem_ord_val > ord_val {
                retrieve = rem_ord_val - ord_val;
            }
        } else if order.side == perp::ISide::sell {
            price = pair.bidPrice;
            qty = order.qty - order.execQty;
            qty = trunc(qty, pair.baseFloatDigit);
        }

        // println!("price -----({}----{}", price, qty);
        if price > 0.0 && qty > 0.0 {
            let time = SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_millis();
            let trade = perp::IPerpTrade {
                tradeID: ObjectId::new().to_string(),
                ordID: order.ordID.clone(),
                userCode: order.userCode.clone(),
                execOrdID: "bot".to_string(),
                execUserCode: "bot".to_string(),
                price: price,
                qty: qty,
                //side: order.side.clone(),
                side: order.side,
                isMaker: false,
                time: time,
                trade_type: "market".to_string(),
                retrieve: retrieve,

                isSL:order.isSL,
                isTP:order.isTP,
                action:order.action,
                leverage:order.leverage

            };
            let key = format!("{}_{}_{}", pair.symbol, trade.userCode, trade.ordID);

            let trade_str: String = serde_json::to_string(&trade).unwrap();
            let _: () = perp_trade_redis
                .hset(&key.clone(), &trade.tradeID, &trade_str).await
                .unwrap();

            return Ok(());
        } else {
            return Ok(());
        }
    }

    pub async fn l_bot(
        self,
        order: perp::PerpOrderLimit,
        pair: perp::IPair
    ) -> Result<(), perp::ConnErr> {
        // println!("Limit bot entry");

        let perp_ord_redis: PerpOrdRedis = PerpOrdRedis { redis_con: self.redis_con.clone() };
        let perp_trade_redis = PerpTradeRedis {
            redis_con: self.redis_con.clone(),
            // producer:self.producer.clone()
        };

        /*   if
        (pair.tradeBot.to_string() == "true" &&
            order.side == spot::ISide::buy &&
            order.price >= pair.askPrice) ||
        (order.side == spot::ISide::sell && order.price <= pair.bidPrice)
    {
        if order.matching == true {
            return Ok(());
        }
        order.matching = true;


        let l_match = perp_ord_redis.is_matching(
        &format!("{:?}_limit_{}", order.side, pair.symbol),
        &spot::ISpotOrder::from(order.clone())).await;

        if !l_match {
            return Ok(());
        }
        let mut retrieve: f64 = 0.0;
        let mut price = 0.0;

        if order.side == spot::ISide::buy {
            price = pair.askPrice;
        }
        if order.side == spot::ISide::buy {
            price = pair.bidPrice;
        }

        let qty = order.qty - order.execQty;
        let time = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_millis();

        let bord_val = mult(order.price, pair.quoteDecimals, qty, pair.baseFloatDigit);
        let sord_val = mult(price, pair.quoteDecimals, qty, pair.baseFloatDigit);
        if bord_val > sord_val {
             retrieve = sub(bord_val, sord_val, pair.orderValueDecimals);
        }

        let trade: spot::ISpotTrade = spot::ISpotTrade {
            tradeID: ObjectId::new().to_string(),
            ordID: order.ordID.clone(),
            userCode: order.userCode.clone(),
            execOrdID: "bot".to_string(),
            execUserCode: "bot".to_string(),
            price: price,
            qty: qty,
            //side: order.side.clone(),
            side:spot::ISide::buy,
            isMaker: false,
            time: time,
            trade_type: "limit".to_string(),
            retrieve: retrieve,
        };

        let key: String = format!(
            "{}_{}_{}",
            pair.symbol,
            trade.userCode,
            trade.ordID
        );
        
        let trade_str: String = serde_json::to_string(&trade).unwrap();
        let _: () = perp_trade_redis.hset(&key.clone(), &trade.tradeID, &trade_str).await.unwrap();

        let key_del: String = format!("{:?}_limit_{}", order.side, pair.symbol);
        let _: () = perp_ord_redis.hdel(&key_del,&order.ordID).await.unwrap();

        return Ok(());
    } else {
        return Ok(());
    } */
        return Ok(());
    }
}
