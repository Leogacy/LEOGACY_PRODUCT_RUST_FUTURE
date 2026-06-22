use redis::{ aio::MultiplexedConnection, AsyncCommands };
use std::collections::HashMap;
use serde_json::Value;

pub use crate::models::perp::IPerpOrder as IPerpOrder;

#[derive(Debug)]
pub enum ConnErr {
    RedisError(String),
}

pub struct PerpOrdRedis {
    pub redis_con: MultiplexedConnection,
}

impl PerpOrdRedis {
    pub async fn hset(&mut self, key: &str, field: &str, value: &str) -> Result<i32, ConnErr> {
        let result = self.redis_con
            .hset(format!("perpOrder_{}", key), field, value).await
            .map_err(|e| ConnErr::RedisError(e.to_string()))?;
        //println!("resultresult {}",result);
        Ok(result)
    }

    pub async fn hdel(&mut self, key: &str, field: &str) -> Result<(), ConnErr> {
        let result = self.redis_con
            .hdel(format!("perpOrder_{}", key), field).await
            .map_err(|e| ConnErr::RedisError(e.to_string()))?;

        Ok(result)
    }

    pub async fn is_matching(&self, id: &str, data: &IPerpOrder) -> bool {
        let script =
            r#"
            local key = KEYS[1]
            local field = ARGV[1]
            local newValStr = ARGV[2]
            local curValStr = redis.call("HGET", key, field)
    
            if curValStr then
                local curVal = cjson.decode(curValStr)
    
                if tostring(curVal.matching) == "false" then
                    local newVal = cjson.decode(newValStr)
                    redis.call("HSET", key, field, cjson.encode(newVal))
                    return true
                else
                    return nil
                end
            else
                return nil
            end
        "#;

        let new_val_str = match serde_json::to_string(&data) {
            Ok(val) => val,
            Err(_) => {
                return false;
            }
        };

        let result: Option<bool> = match
            redis
                ::cmd("EVAL")
                .arg(script)
                .arg(1)
                .arg(format!("perpOrder_{}", id))
                .arg(&data.ordID)
                .arg(new_val_str)
                .query_async(&mut self.redis_con.clone()).await
        {
            Ok(res) => res,
            Err(_) => {
                return false;
            }
        };
        result.unwrap_or(false)
    }

    pub async fn hgetall(&mut self, key: &str) -> Result<HashMap<String, String>, ConnErr> {
        let result = self.redis_con
            .hgetall(format!("perpOrder_{}", key)).await
            .map_err(|e| {
                eprintln!("Redis error: {}", e.to_string());
                ConnErr::RedisError(e.to_string())
            })
            .unwrap_or_else(|_| HashMap::new());

        Ok(result)
    }

    pub async fn hget(&mut self, key: &str, fields: &[&str]) -> Result<Vec<String>, ()> {
        let result: Vec<String> = match
            self.redis_con.hget(format!("perpPair_{}", key), &fields).await
        {
            Ok(data) => data,
            Err(err) => { Vec::new() }
        };

        Ok(result)
    }

    pub async fn hget_pair(&mut self, key: &str) -> Result<Vec<String>, ()> {
        // Try to get the value from the hash
        let redis_result: redis::RedisResult<Option<String>> = self.redis_con.hget(
            "perpetualPairdata",
            key
        ).await;

        let result = match redis_result {
            Ok(Some(data)) => {
                // println!("--------redis_result---{:?}", data);

                // Try parsing JSON
                let parsed: serde_json::Result<Value> = serde_json::from_str(&data);
                // println!("--------parsedparsedparsedparsed---{:?}", parsed);

                match parsed {
                    Ok(Value::Object(map)) => {
                        let desired_keys = [
                            "_id",
                            "tikerRoot",
                            "baseCoinSymbol",
                            "baseCoinId",
                            "baseFloatDigit",
                            "quoteCoinSymbol",
                            "quoteCoinId",
                            "quoteFloatDigit",
                            "minQuantity",
                            "maxQuantity",
                            "minOrderValue",
                            "makerFee",
                            "takerFee",
                            "markPrice",
                            "askPrice",
                            "bidPrice",
                            "status",
                            "tradeBot"
                        ];

                        // Collect all values as strings
                        desired_keys
                            .iter()
                            .map(|k| {
                                match map.get(*k) {
                                    Some(Value::String(s)) => s.clone(),
                                    Some(v) => v.to_string(), // number, bool, etc.
                                    None => "".to_string(), // or use "null"
                                }
                            })
                            .collect::<Vec<String>>()
                    }
                    _ => Vec::new(), // Not a valid array
                }
            }
            Ok(None) => Vec::new(), // Key doesn't exist
            Err(_) => Vec::new(), // Redis error
        };

        Ok(result)
    }

    pub async fn keys(&mut self, key: &str) -> Result<Vec<String>, ()> {
        match self.redis_con.keys(&key).await {
            Ok(data) => { Ok(data) }
            Err(err) => {
                eprintln!("Redis hget error: {:?}", err);
                Err(())
            }
        }
    }

    pub async fn hkeys(&mut self, key: &str) -> Result<Vec<String>, ()> {
        match self.redis_con.hkeys(&key).await {
            Ok(data) => { Ok(data) }
            Err(err) => {
                eprintln!("Redis hget error: {:?}", err);
                Err(())
            }
        }
    }
}
