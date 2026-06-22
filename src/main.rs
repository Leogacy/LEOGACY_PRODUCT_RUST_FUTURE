// USE PACKAGE
use actix_web::{ web, App, HttpServer };
use std::io;
use tokio::{ task, try_join };

// IMPORT MODULE
mod controllers;
mod models;
mod lib;
mod config;

async fn run_cron_job(app_state: web::Data<models::state::AppState>) {
    let perp_match_engine = controllers::matchengine::Matchengine::new(app_state.clone());
    if let Err(e) = perp_match_engine.await.all_symbol().await {
        eprintln!("Error running perp_match_engine: {:?}", e);
    }
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let config = config::config::AppConfig::from_env();
    let redis_client: redis::Client = redis::Client::open(config.redis_url).unwrap();

    let app_state = web::Data::new(models::state::AppState {
        redis_client,
    });

    let _cron_job: tokio::task::JoinHandle<()> = task::spawn(run_cron_job(app_state.clone()));

    let http_server = HttpServer::new(move || { App::new().app_data(app_state.clone()) })
        .workers(4)
        .bind(("127.0.0.1", config.app_port))?
        .run();

    try_join!(http_server)?;

    Ok(())
}
