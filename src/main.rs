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
                    let mut buf = [0; 512];
                    loop {
                        let bytes_read = stream.read(&mut buf).await.unwrap();
                        if bytes_read == 0 {
                            break;
                        }
                        let command = parse_command(&buf).unwrap();
                        println!("{:?}", command);
                        stream.write_all(b"+PONG\r\n").await.unwrap();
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
        let mut element = parts.next()?.split("\r\n");
        let s: usize = element.next()?.strip_prefix('$')?.parse().unwrap();
        println!("The size of element {} in the command is {s}", i + 1);
        let content: String = element.next()?.parse().unwrap();
        commands.push(content);
    }
    Some(commands)
}
