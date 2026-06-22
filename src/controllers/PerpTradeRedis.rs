use redis::{ aio::MultiplexedConnection, AsyncCommands };

#[derive(Debug)]
pub enum ConnErr {
    RedisError(String),
}

pub struct PerpTradeRedis {
    pub redis_con: MultiplexedConnection,
    // pub producer: FutureProducer,
}

impl PerpTradeRedis {
    pub async fn hset(&mut self, key: &str, field: &str, value: &str) -> Result<(), ConnErr> {
        let result = self.redis_con
            .hset(format!("perpTrade_{}", key), field, value).await
            .map_err(|e| ConnErr::RedisError(e.to_string()))?;

        Ok(result)
    }
}
