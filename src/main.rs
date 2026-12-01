use std::collections::HashMap;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:6379").await.unwrap();

    println!("Rudis listening on port 6379");

    loop {
        let stream = listener.accept().await;

        match stream {
            Ok((mut stream, _)) => {
                println!("New connection: {:?}", &stream.peer_addr().unwrap());
                tokio::spawn(async move {
                    let mut data = HashMap::new();
                    let mut buf = [0; 512];
                    loop {
                        let bytes_read = stream.read(&mut buf).await.unwrap();
                        if bytes_read == 0 {
                            break;
                        }
                        let command = parse_command(&buf).unwrap();
                        println!("{:?}", command);
                        match command[0].as_str() {
                            "SET" => {
                                data.insert(command[1].clone(), command[2].clone());
                                stream.write_all(b"+OK\r\n").await.unwrap();
                            }
                            "GET" => {
                                stream
                                    .write_all(
                                        return_string(data.get(&command[1]).unwrap()).as_bytes(),
                                    )
                                    .await
                                    .unwrap();
                            }
                            "ECHO" => {
                                stream
                                    .write_all(return_string(&command[1]).as_bytes())
                                    .await
                                    .unwrap();
                            }
                            "PING" => {
                                stream.write_all(b"+PONG\r\n").await.unwrap();
                            }
                            _ => {
                                stream.write_all(b"+UNKNOWN\r\n").await.unwrap();
                            }
                        }
                    }
                });
            }
            Err(e) => {
                println!("Error: {e}");
            }
        }
    }
}

fn parse_command(buf: &[u8]) -> Option<Vec<String>> {
    let command = std::str::from_utf8(buf).ok()?;
    let mut parts = command.split("\r\n");
    let size: usize = parts.next()?.strip_prefix('*')?.parse().unwrap();
    let mut commands: Vec<String> = Vec::new();
    for i in 0..size {
        let s: usize = parts.next()?.strip_prefix('$')?.parse().unwrap();
        println!("The size of element {} in the command is {s}", i + 1);
        let content: String = parts.next()?.parse().unwrap();
        commands.push(if i == 0 {
            content.to_uppercase()
        } else {
            content
        });
    }
    Some(commands)
}

fn return_string(str: &str) -> String {
    format!("${}\r\n{}\r\n", str.len(), str)
}
