use axum::{
    Router,
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Json},
    routing::get,
};
use dotenvy::dotenv;
use serde::{Deserialize, Serialize};
use std::{env, net::SocketAddr};
use taskchampion::{
    Operations, Replica, ServerConfig, Status, StorageConfig, Task,
    chrono::{DateTime, Utc},
};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
};
use uuid::Uuid;

type Timestamp = DateTime<Utc>;

// A simple in-memory representation of a task for API responses
#[derive(Serialize, Deserialize, Clone, Debug)]
struct ApiTask {
    uuid: Uuid,
    status: String,
    description: String,
    entry: Option<Timestamp>,
    priority: String,
    wait: Option<Timestamp>,
    tags: Vec<String>,
    modified: Option<Timestamp>,
    due: Option<Timestamp>,
}

impl From<Task> for ApiTask {
    fn from(task: Task) -> Self {
        ApiTask {
            uuid: task.get_uuid(),
            status: task.get_status().to_string(),
            description: task.get_description().to_string(),
            entry: task.get_entry(),
            priority: task.get_priority().to_string(),
            wait: task.get_wait(),
            tags: task.get_tags().map(|t| t.to_string()).collect(),
            modified: task.get_modified(),
            due: task.get_due(),
        }
    }
}

// A dedicated struct for the create task payload.
#[derive(Deserialize, Debug)]
struct CreateTaskPayload {
    description: String,
    // project: String,
}

// Commands that we can send to the replica actor task
#[derive(Debug)]
enum ReplicaCommand {
    GetAllTasks {
        resp: oneshot::Sender<Vec<ApiTask>>,
    },
    CreateTask {
        description: String,
        // project: String,
        resp: oneshot::Sender<ApiTask>,
    },
}

// The shared state for our Axum application, containing a channel sender
#[derive(Clone)]
struct AppState {
    sender: mpsc::Sender<ReplicaCommand>,
}

// This is the actor task that will own the Replica and process commands
fn replica_actor(mut replica: Replica, mut receiver: mpsc::Receiver<ReplicaCommand>) {
    let client_id = env::var("CLIENT_ID").expect("CLIENT_ID must be set in .env file");
    let secret = env::var("ENCRYPTION_SECRET").expect("ENCRYPTION_SECRET must be set in .env file");
    let server_config = ServerConfig::Remote {
        url: "http://127.0.0.1:5000".to_string(),
        client_id: Uuid::parse_str(&client_id).unwrap(),
        encryption_secret: secret.into_bytes(),
    };
    let mut server = Box::new(server_config.into_server().unwrap());
    while let Some(cmd) = receiver.blocking_recv() {
        match cmd {
            ReplicaCommand::GetAllTasks { resp } => {
                replica
                    .sync(&mut server, false)
                    .map_err(|e| e.to_string())
                    .unwrap();
                let tasks = replica.all_tasks().unwrap();
                let api_tasks: Vec<ApiTask> = tasks.into_values().map(ApiTask::from).collect();
                resp.send(api_tasks).unwrap();
            }
            ReplicaCommand::CreateTask { description, resp } => {
                let now = Utc::now();
                let mut ops = Operations::new();
                let mut new_task = replica.create_task(Uuid::new_v4(), &mut ops).unwrap();
                new_task.set_status(Status::Pending, &mut ops).unwrap();
                new_task.set_description(description, &mut ops).unwrap();
                new_task.set_entry(Some(now), &mut ops).unwrap();
                replica.commit_operations(ops).unwrap();
                replica
                    .sync(&mut server, false)
                    .map_err(|e| e.to_string())
                    .unwrap();
                resp.send(new_task.into()).unwrap();
            }
        }
    }
}

#[tokio::main]
async fn main() {
    // Load environment variables from .env file
    dotenv().ok();

    // Create a channel for communicating with the replica actor
    let (sender, receiver) = mpsc::channel(32);

    // Spawn the replica actor task
    tokio::task::spawn_blocking(move || {
        // Create the Replica here, on the thread where it will live.
        let storage = StorageConfig::InMemory
            .into_storage()
            .expect("Failed to create storage");
        let replica = Replica::new(storage);
        // Now, start the actor loop.
        replica_actor(replica, receiver)
    });

    let app_state = AppState { sender };

    // build our application with routes
    let app = Router::new()
        .route("/api/tasks", get(get_tasks).post(create_task))
        .with_state(app_state);

    // run it
    let addr = SocketAddr::from(([127, 0, 0, 1], 8080));
    let listener = TcpListener::bind(addr).await.unwrap();
    println!("listening on {}", listener.local_addr().unwrap());
    axum::serve(listener, app).await.unwrap();
}

// Axum handler to get all tasks
async fn get_tasks(State(state): State<AppState>) -> impl IntoResponse {
    let (tx, rx) = oneshot::channel();
    let cmd = ReplicaCommand::GetAllTasks { resp: tx };

    state.sender.send(cmd).await.unwrap();
    let api_tasks = rx.await.unwrap();

    (StatusCode::OK, Json(api_tasks))
}

// Axum handler to create a new task
async fn create_task(
    State(state): State<AppState>,
    Json(payload): Json<CreateTaskPayload>,
) -> impl IntoResponse {
    let (tx, rx) = oneshot::channel();
    let cmd = ReplicaCommand::CreateTask {
        description: payload.description,
        // project: payload.project,
        resp: tx,
    };

    state.sender.send(cmd).await.unwrap();
    let new_task = rx.await.unwrap();

    (StatusCode::CREATED, Json(new_task))
}
