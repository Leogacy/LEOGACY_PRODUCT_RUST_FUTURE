use redis::Client as RedisClient;
#[derive(Clone)]
pub struct AppState {
    pub redis_client: RedisClient,
}