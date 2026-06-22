use dotenv::dotenv;
use serde::Deserialize;
use std::env;

#[derive(Debug, Deserialize)]
pub struct AppConfig {
    pub redis_url: String,
    pub app_port: u16,
    pub debug: bool,
}

impl AppConfig {
    pub fn from_env() -> Self {
        
        dotenv().ok();

        let redis_url = env::var("REDIS_URL").expect("REDIS_URL must be set");
        println!("redis_url {}", redis_url);
        let app_port = env::var("PORT")
            .expect("PORT must be set")
            .parse::<u16>()
            .expect("PORT must be a valid u16");
        let debug = env::var("DEBUG")
            .expect("DEBUG must be set")
            .parse::<bool>()
            .expect("DEBUG must be a valid bool");

        AppConfig {
            redis_url,
            app_port,
            debug,
        }
    }
}