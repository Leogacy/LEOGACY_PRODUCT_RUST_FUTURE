use serde::{ Deserialize, Serialize };

#[derive(Debug)]
pub enum ConnErr {
    ConnectionError(String),
    OperationError(String),
    ParseError(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IPair {
    pub symbol: String,
    pub baseCoinId: String,
    pub baseCoin: String,
    pub baseFloatDigit: u32,
    pub quoteCoinId: String,
    pub quoteCoin: String,
    pub quoteDecimals: u32,
    pub orderValueDecimals: usize,
    pub minOrderQty: f64,
    pub minOrderValue: String,
    pub makerFee: String,
    pub takerFee: String,
    pub markPrice: f64,
    pub askPrice: f64,
    pub bidPrice: f64,
    pub tradeBot: bool,
    pub lastPriceDown: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PerpOrderMarket {
    pub price: f64,
    pub ordID: String,
    pub userCode: String,
    pub side: ISide,
    pub time: u128,
    pub qty: f64,
    pub ordVal: f64,
    pub execQty: f64,
    pub execOrdVal: f64,
    pub matching: bool,

    pub action: String,
    pub isTP: bool,
    pub isSL: bool,
    pub leverage: u32,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PerpOrderLimit {
    pub price: f64,
    pub ordID: String,
    pub userCode: String,
    pub side: ISide,
    pub time: u128,
    pub qty: f64,
    pub ordVal: f64,
    pub execQty: f64,
    pub execOrdVal: f64,
    pub matching: bool,
    pub isBotOrder: bool,

    pub action: String,
    pub isTP: bool,
    pub isSL: bool,
    pub leverage: u32,
}
#[derive(Default, Debug, Clone)]
pub struct CronState {
    pub buy_market: bool,
    pub sell_market: bool,
    pub limit: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum ISide {
    buy,
    sell,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IPerpTrade {
    pub tradeID: String,
    pub ordID: String,
    pub userCode: String,
    pub execOrdID: String,
    pub execUserCode: String,
    pub price: f64,
    pub qty: f64,
    pub side: ISide,
    pub isMaker: bool,
    pub time: u128,
    pub trade_type: String,
    pub retrieve: f64,
    
    pub action: String,
    pub isTP: bool,
    pub isSL: bool,
    pub leverage: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IPerpOrder {
    pub price: f64,
    pub ordID: String,
    pub userCode: String,
    pub side: ISide,
    pub time: u128,
    pub qty: f64,
    pub ordVal: f64,
    pub execQty: f64,
    pub execOrdVal: f64,
    pub matching: bool,
        
    pub action: String,
    pub isTP: bool,
    pub isSL: bool,
    pub leverage: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IPerpOrderLimit {
    pub price: f64,
    pub ordID: String,
    pub userCode: String,
    pub side: ISide,
    pub time: u128,
    pub qty: f64,
    pub ordVal: f64,
    pub execQty: f64,
    pub execOrdVal: f64,
    pub matching: bool,

    pub action: String,
    pub isTP: bool,
    pub isSL: bool,
    pub leverage: u32,
}
