use std::cmp;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[derive(Clone)]
enum Data {
    Str(String),
    List(Vec<String>),
    Stream(Vec<Entry>),
}

#[derive(Clone)]
struct Entry {
    id: String,
    fields: Vec<(String, String)>,
}

#[derive(Clone)]
struct Value {
    content: Data,
    expiry: Option<Instant>,
}

#[tokio::main]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:6379").await.unwrap();

    let data = Arc::new(Mutex::new(HashMap::new()));

    println!("Rudis listening on port 6379");

    loop {
        let stream = listener.accept().await;

        match stream {
            Ok((mut stream, _)) => {
                println!("New connection: {:?}", &stream.peer_addr().unwrap());
                let data = Arc::clone(&data);
                tokio::spawn(async move {
                    let mut buf = [0; 512];
                    let mut queued: Vec<Vec<String>> = Vec::new();
                    loop {
                        let bytes_read = stream.read(&mut buf).await.unwrap();
                        if bytes_read == 0 {
                            break;
                        }
                        let command = parse_command(&buf).unwrap();
                        if queued.is_empty() {
                            match command[0].as_str() {
                                "SET" => {
                                    let mut val = Value {
                                        content: Data::Str(command[2].clone()),
                                        expiry: None,
                                    };
                                    if let Some(option) = command.get(3) {
                                        if option.to_uppercase() == "PX" {
                                            val.expiry = Some(
                                                Instant::now()
                                                    + Duration::from_millis(
                                                        command[4].parse().unwrap(),
                                                    ),
                                            );
                                        }
                                    }
                                    data.lock().unwrap().insert(command[1].clone(), val);
                                    stream.write_all(b"+OK\r\n").await.unwrap();
                                }
                                "GET" => {
                                    let val = data.lock().unwrap().get(&command[1]).cloned();
                                    let res = match &val {
                                        Some(v) => match &v.content {
                                            Data::Str(c) => {
                                                let parsed = return_string(&c);
                                                match v.expiry {
                                                    Some(i) => {
                                                        if Instant::now() > i {
                                                            String::from("$-1\r\n")
                                                        } else {
                                                            parsed
                                                        }
                                                    }
                                                    None => parsed,
                                                }
                                            }
                                            _ => String::from("$-1\r\n"),
                                        },
                                        None => String::from("$-1\r\n"),
                                    };
                                    stream.write_all(res.as_bytes()).await.unwrap();
                                }
                                "RPUSH" => {
                                    let res = {
                                        let mut existing = data.lock().unwrap();
                                        add_to_list(&mut existing, &command, false)
                                    };
                                    stream.write_all(res.as_bytes()).await.unwrap();
                                }
                                "LPUSH" => {
                                    let res = {
                                        let mut existing = data.lock().unwrap();
                                        add_to_list(&mut existing, &command, true)
                                    };
                                    stream.write_all(res.as_bytes()).await.unwrap();
                                }
                                "LRANGE" => {
                                    let res = {
                                        let existing = data.lock().unwrap();
                                        if let Some(d) = &existing.get(&command[1]) {
                                            if let Data::List(list) = &d.content {
                                                let len = i8::try_from(list.len()).unwrap();
                                                let start = parse_index(
                                                    command[2].parse().unwrap(),
                                                    len,
                                                    true,
                                                );
                                                let end = parse_index(
                                                    command[3].parse().unwrap(),
                                                    len,
                                                    false,
                                                );
                                                if start <= end && start < len {
                                                    let mut arr = format!(
                                                        "*{}\r\n",
                                                        cmp::min(end + 1, len) - start
                                                    );
                                                    for i in start..cmp::min(end + 1, len) {
                                                        arr += &return_string(
                                                            list[i as usize].as_str(),
                                                        );
                                                    }
                                                    arr
                                                } else {
                                                    String::from("*0\r\n")
                                                }
                                            } else {
                                                String::from("*0\r\n")
                                            }
                                        } else {
                                            String::from("*0\r\n")
                                        }
                                    };
                                    stream.write_all(res.as_bytes()).await.unwrap();
                                }
                                "LLEN" => {
                                    let length =
                                        if let Some(res) = data.lock().unwrap().get(&command[1]) {
                                            match &res.content {
                                                Data::List(l) => l.len(),
                                                _ => 0,
                                            }
                                        } else {
                                            0
                                        };
                                    let res = format!(":{length}\r\n");
                                    stream.write_all(res.as_bytes()).await.unwrap();
                                }
                                "LPOP" => {
                                    let first = {
                                        match data
                                            .lock()
                                            .unwrap()
                                            .get_mut(&command[1])
                                            .map(|v| &mut v.content)
                                        {
                                            Some(Data::List(l)) => {
                                                if let Some(num) = &command.get(2) {
                                                    let num: usize = num.parse().unwrap();
                                                    let mut arr = format!("*{}\r\n", num);
                                                    for _ in 0..cmp::min(l.len(), num) {
                                                        arr += &return_string(l.remove(0).as_str());
                                                    }
                                                    arr
                                                } else {
                                                    let w = l.remove(0);
                                                    return_string(&w)
                                                }
                                            }
                                            _ => String::from("$-1\r\n"),
                                        }
                                    };
                                    stream.write_all(first.as_bytes()).await.unwrap();
                                }
                                "BLPOP" => {
                                    let timeout: f64 = command.get(2).unwrap().parse().unwrap();
                                    let res = {
                                        let mut sent = false;
                                        let target =
                                            Instant::now() + Duration::from_secs_f64(timeout);
                                        let mut arr = String::new();
                                        while !sent && (timeout == 0.0 || Instant::now() < target) {
                                            {
                                                let mut existing = data.lock().unwrap();
                                                if let Some(res) = existing.get_mut(&command[1])
                                                    && let Data::List(content) = &mut res.content
                                                    && content.len() > 0
                                                {
                                                    sent = true;
                                                    arr = format!(
                                                        "*2\r\n{}{}",
                                                        return_string(&command[1]),
                                                        return_string(&content.remove(0))
                                                    )
                                                }
                                            }
                                            tokio::time::sleep(Duration::from_millis(10)).await
                                        }
                                        if sent { arr } else { String::from("*-1\r\n") }
                                    };
                                    stream.write_all(res.as_bytes()).await.unwrap();
                                }
                                "TYPE" => {
                                    let res = {
                                        let existing = data.lock().unwrap();
                                        let entry = existing.get(&command[1]);
                                        if entry.is_none() {
                                            "+none\r\n"
                                        } else {
                                            match entry.unwrap().content {
                                                Data::List(_) => "+list\r\n",
                                                Data::Str(_) => "+string\r\n",
                                                Data::Stream(_) => "+stream\r\n",
                                            }
                                        }
                                    };
                                    stream.write_all(res.as_bytes()).await.unwrap();
                                }
                                "XADD" => {
                                    let res = {
                                        let mut fields = Vec::new();
                                        for i in 0..(command.len() - 2) / 2 {
                                            fields.push((
                                                String::from(&command[3 + i * 2]),
                                                String::from(&command[4 + i * 2]),
                                            ));
                                        }
                                        let mut new = Entry {
                                            id: command[2].clone(),
                                            fields,
                                        };
                                        let auto = command[2] == "*";
                                        let timestamp: Vec<&str> = command[2].split('-').collect();
                                        let first: u128 = if auto {
                                            SystemTime::now()
                                                .duration_since(UNIX_EPOCH)
                                                .unwrap()
                                                .as_millis()
                                        } else {
                                            timestamp[0].parse().unwrap()
                                        };
                                        let mut existing = data.lock().unwrap();
                                        if first == 0 && timestamp[1] == "0" {
                                            String::from(
                                                "-ERR The ID specified in XADD must be greater than 0-0\r\n",
                                            )
                                        } else {
                                            let mut valid = true;
                                            let time = if let Some(Value {
                                                content: Data::Stream(val),
                                                ..
                                            }) = existing.get_mut(&command[1])
                                            {
                                                let prev: Vec<u128> = val[val.len() - 1]
                                                    .id
                                                    .split('-')
                                                    .map(|e| e.parse().unwrap())
                                                    .collect();
                                                let id = if auto || timestamp[1] == "*" {
                                                    format!(
                                                        "{}-{}",
                                                        first,
                                                        if prev[0] == first {
                                                            prev[1] + 1
                                                        } else {
                                                            0
                                                        }
                                                    )
                                                } else {
                                                    command[2].clone()
                                                };
                                                new.id = id.clone();
                                                let second: u128 = if auto {
                                                    0
                                                } else {
                                                    id.split("-").collect::<Vec<&str>>()[1]
                                                        .parse()
                                                        .unwrap()
                                                };
                                                valid = !(first < prev[0]
                                                    || (first == prev[0] && second <= prev[1]));
                                                let t = new.id.clone();
                                                if valid {
                                                    val.push(new);
                                                }
                                                t
                                            } else {
                                                new.id = format!(
                                                    "{}-{}",
                                                    first,
                                                    if auto {
                                                        "0"
                                                    } else {
                                                        if timestamp[1] == "*" {
                                                            if first == 0 { "1" } else { "0" }
                                                        } else {
                                                            timestamp[1]
                                                        }
                                                    }
                                                );
                                                let t = new.id.clone();
                                                existing.insert(
                                                    command[1].clone(),
                                                    Value {
                                                        content: Data::Stream(vec![new]),
                                                        expiry: None,
                                                    },
                                                );
                                                t
                                            };
                                            if valid {
                                                return_string(&time)
                                            } else {
                                                String::from(
                                                    "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n",
                                                )
                                            }
                                        }
                                    };
                                    stream.write_all(res.as_bytes()).await.unwrap();
                                }
                                "XRANGE" => {
                                    let res = {
                                        if let Some(Value {
                                            content: Data::Stream(entries),
                                            ..
                                        }) = data.lock().unwrap().get(&command[1])
                                        {
                                            let (start, sequence) = parse_timestamp(&command[2]);
                                            let (end, eseq) = if &command[3] == "+" {
                                                (0, 0)
                                            } else {
                                                parse_timestamp(&command[3])
                                            };
                                            let entries: Vec<&Entry> = entries
                                                .iter()
                                                .filter(|e| {
                                                    let (first, seq) = parse_timestamp(&e.id);
                                                    start <= first
                                                        && seq >= sequence
                                                        && (&command[3] == "+"
                                                            || end > first
                                                            || (end == first
                                                                && (eseq == 0 || eseq >= seq)))
                                                })
                                                .collect();
                                            parse_stream(entries)
                                        } else {
                                            String::from("Missing stream entry")
                                        }
                                    };
                                    stream.write_all(res.as_bytes()).await.unwrap();
                                }
                                "XREAD" => match command[1].to_uppercase().as_str() {
                                    "STREAMS" => {
                                        let res = {
                                            let existing = data.lock().unwrap();
                                            get_streams(&existing, &command)
                                        };
                                        stream.write_all(res.as_bytes()).await.unwrap();
                                    }
                                    "BLOCK" => {
                                        let timeout: u64 = command.get(2).unwrap().parse().unwrap();
                                        let res = {
                                            let mut sent = false;
                                            let target =
                                                Instant::now() + Duration::from_millis(timeout);
                                            let mut arr = String::new();
                                            let mut new_command = command[2..].to_vec();
                                            {
                                                let existing = data.lock().unwrap();
                                                let half = new_command.len() / 2 + 1;
                                                for i in 2..half {
                                                    if new_command[half + i - 2] == "$" {
                                                        new_command[half + i - 2] =
                                                            if let Some(Value {
                                                                content: Data::Stream(entries),
                                                                ..
                                                            }) = existing.get(&new_command[i])
                                                            {
                                                                entries
                                                                    .last()
                                                                    .map(|e| e.id.clone())
                                                                    .unwrap()
                                                            } else {
                                                                String::from("0-0")
                                                            }
                                                    }
                                                }
                                            }
                                            while !sent && (timeout == 0 || Instant::now() < target)
                                            {
                                                {
                                                    let existing = data.lock().unwrap();
                                                    let found =
                                                        get_streams(&existing, &new_command);
                                                    if found.len() > 0 {
                                                        sent = true;
                                                        arr = found;
                                                    }
                                                }
                                                tokio::time::sleep(Duration::from_millis(10)).await
                                            }
                                            println!("{}", sent);
                                            if sent { arr } else { String::from("*-1\r\n") }
                                        };
                                        stream.write_all(res.as_bytes()).await.unwrap();
                                    }
                                    _ => {
                                        stream.write_all("+UNKNOWN\r\n".as_bytes()).await.unwrap();
                                    }
                                },
                                "INCR" => {
                                    let res = {
                                        let mut existing = data.lock().unwrap();
                                        if let Some(val) = existing.get_mut(&command[1]) {
                                            match val.content.clone() {
                                                Data::Str(v) => {
                                                    let r = v.parse::<i32>();
                                                    match r {
                                                        Ok(n) => {
                                                            val.content =
                                                                Data::Str((n + 1).to_string());
                                                            format!(":{}\r\n", { n + 1 })
                                                        }
                                                        Err(_) => String::from(
                                                            "-ERR value is not an integer or out of range\r\n",
                                                        ),
                                                    }
                                                }
                                                _ => String::from(
                                                    "-ERR value is not an integer or out of range\r\n",
                                                ),
                                            }
                                        } else {
                                            let val = Value {
                                                content: Data::Str(String::from("1")),
                                                expiry: None,
                                            };
                                            existing.insert(command[1].clone(), val);
                                            String::from(":1\r\n")
                                        }
                                    };
                                    stream.write_all(res.as_bytes()).await.unwrap();
                                }
                                "MULTI" => {
                                    queued.push(command);
                                    stream.write_all(b"+OK\r\n").await.unwrap();
                                }
                                "EXEC" => {
                                    stream
                                        .write_all(b"-ERR EXEC without MULTI\r\n")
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
                        } else {
                            if command[0] == "EXEC" && queued.len() == 1 {
                                queued.remove(0);
                                stream.write_all(b"*0\r\n").await.unwrap();
                            } else {
                                queued.push(command);
                                stream.write_all(b"+QUEUED\r\n").await.unwrap();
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
        parts.next();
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

fn parse_index(val: i8, len: i8, zero: bool) -> i8 {
    if val * -1 > len && zero {
        0
    } else if val < 0 {
        len + val
    } else {
        val
    }
}

fn add_to_list(
    existing: &mut MutexGuard<HashMap<String, Value>>,
    command: &Vec<String>,
    append: bool,
) -> String {
    let entry = existing.entry(command[1].clone()).or_insert(Value {
        content: Data::List(vec![]),
        expiry: None,
    });
    if let Data::List(list) = &mut entry.content {
        for i in 2..command.len() {
            if append {
                list.insert(0, command[i].clone());
            } else {
                list.push(command[i].clone());
            }
        }
        format!(":{}\r\n", { list.len() })
    } else {
        String::from("-WRONG TYPE\r\n")
    }
}

fn parse_stream(entries: Vec<&Entry>) -> String {
    let mut res = format!("*{}\r\n", entries.len());
    for entry in entries {
        res += &format!("*2\r\n{}", &return_string(&entry.id));
        res += &format!("*{}\r\n", entry.fields.len() * 2);
        for field in &entry.fields {
            res += &return_string(&field.0);
            res += &return_string(&field.1);
        }
    }
    res
}

fn parse_timestamp(timestamp: &str) -> (u128, u128) {
    if timestamp == "-" {
        (0, 0)
    } else if timestamp.contains("-") {
        let nums: Vec<&str> = timestamp.split("-").collect();
        (
            nums.get(0).unwrap().parse().unwrap(),
            nums.get(1).unwrap().parse().unwrap(),
        )
    } else {
        (timestamp.parse().unwrap(), 0)
    }
}

fn get_streams(existing: &HashMap<String, Value>, command: &Vec<String>) -> String {
    let mut valid = 0;
    let half = command.len() / 2 + 1;
    let mut parsed = String::from("");
    for i in 2..half {
        if let Some(Value {
            content: Data::Stream(entries),
            ..
        }) = existing.get(&command[i])
        {
            let id = &command[half + i - 2];
            let (start, sequence) = parse_timestamp(if id == "$" {
                &entries.get(entries.len() - 1).unwrap().id
            } else {
                id
            });
            let entries: Vec<&Entry> = entries
                .iter()
                .filter(|e| {
                    let (first, seq) = parse_timestamp(&e.id);
                    first > start || (start == first && seq > sequence)
                })
                .collect();
            if entries.len() > 0 {
                parsed = parsed + "*2\r\n" + &return_string(&command[i]) + &parse_stream(entries);
                valid += 1;
            }
        }
    }
    if valid > 0 {
        let temp = format!("*{}\r\n", valid);
        temp + &parsed
    } else {
        parsed
    }
}
