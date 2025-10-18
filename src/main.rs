use anyhow::{Context, Result};
use clap::Parser;
use futures::stream::{self, StreamExt};
use serde::Deserialize;
use std::sync::Arc;

/// Search for top GitHub developers by programming language
#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    /// Programming language to search for
    #[arg(short, long, default_value = "python")]
    language: String,

    /// Number of top developers to fetch
    #[arg(short, long, default_value_t = 100)]
    count: usize,

    /// Number of concurrent requests
    #[arg(long, default_value_t = 10)]
    concurrency: usize,
}

#[derive(Debug, Deserialize)]
struct User {
    login: String,
    html_url: String,
}

#[derive(Debug, Deserialize)]
struct SearchResponse {
    items: Vec<User>,
}

async fn get_top_github_developers(language: &str, count: usize) -> Result<Vec<User>> {
    let url = format!(
        "https://api.github.com/search/users?q=language:{}&sort=followers&order=desc",
        language
    );

    let client = reqwest::Client::builder()
        .user_agent("top-github-rust")
        .build()?;

    let response = client
        .get(&url)
        .send()
        .await
        .context("Failed to send request to GitHub API")?;

    if response.status().is_success() {
        let data: SearchResponse = response
            .json()
            .await
            .context("Failed to parse JSON response")?;

        Ok(data.items.into_iter().take(count).collect())
    } else {
        let status = response.status();
        eprintln!(
            "Failed to fetch data from GitHub API. Status code: {}",
            status
        );
        Ok(Vec::new())
    }
}

async fn check_profile(
    client: Arc<reqwest::Client>,
    developer: User,
    idx: usize,
) -> Option<(usize, String)> {
    let developer_name = developer.login;
    let developer_url = developer.html_url;
    let profile_url = format!("{}/{}", developer_url, developer_name);

    match client.get(&profile_url).send().await {
        Ok(response) if response.status().is_success() => {
            Some((idx, developer_name))
        }
        Ok(_) | Err(_) => None,
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    let top_developers = get_top_github_developers(&args.language, args.count).await?;

    if top_developers.is_empty() {
        eprintln!("No developers found or API request failed");
        return Ok(());
    }

    let client = Arc::new(
        reqwest::Client::builder()
            .user_agent("top-github-rust")
            .build()?,
    );

    let total = top_developers.len();

    // Process developers concurrently
    let mut results: Vec<(usize, String)> = stream::iter(top_developers.into_iter().enumerate())
        .map(|(idx, developer)| {
            let client = Arc::clone(&client);
            async move {
                check_profile(client, developer, idx + 1).await
            }
        })
        .buffer_unordered(args.concurrency)
        .filter_map(|result| async move { result })
        .collect()
        .await;

    // Sort by index to maintain order
    results.sort_by_key(|(idx, _)| *idx);

    // Print results in order
    for (idx, name) in results {
        println!("{}/{} {}", idx, total, name);
    }

    Ok(())
}
