# Rudis

![Rust](https://img.shields.io/badge/Rust-B7410E?style=for-the-badge&logo=rust&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-DC382D?style=for-the-badge&logo=redis&logoColor=white)

Rudis is a simple Rust implementation of Redis, a fast and lightweight in-memory data and cache storage server with basic functionalities like setting and retrieving key value paires and lists, processing RESP commands/outputs, interacting with the server, and more coming soon! This was done as my own implementation of CodeCrafters' [Build Your Own Redis Challenge](https://app.codecrafters.io/courses/redis/overview), where I followed its different progression levels to slowly build each feature/mechanism one by one by myself and experiment with other Rust features and my original ideas at the same time!

## Commands

(With Rudis running on port `6379` and all commands are sent in `redis-cli` interactive mode)

### `PING`

Server responds with `PONG`

### `ECHO {text}`

Server responds with `{text}`

### `SET {key} {value}`

Creates a new key value pair or overwrites it if one already exists

### `GET {key}`

Retrieve the value stored in the `{key}`

### `RPUSH {list} [{item}]`

Create a new `{list}` and fill with `{item}`s (any number of arguments) or append them to an existing `{list}`

### `LRANGE {list} {start} {end}`

Retrieve values stored in `{list}` in range [`{start}`,`{end}`], returns empty array if `{list}` doesn't exist or if indexes are invalid (currently only positive indexes are supported)