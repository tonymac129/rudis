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

### `LPUSH {list} [{item}]`

Create a new `{list}` and fill with `{item}`s (any number of arguments) or insert them at the beginning of an existing `{list}`

### `LRANGE {list} {start} {end}`

Retrieve values stored in `{list}` in range [`{start}`,`{end}`], returns empty array if `{list}` doesn't exist or if indexes are invalid. Both positive and negative (counting back from last element) indexes work.

### `LLEN {list}`

Retrieve the length of `{the list}`, `0` if the list doesn't exist.

### `LPOP {list} {number}`

Remove the first `{number}` (1 if `{number}` isn't supplied) of elements in `{list}` and return them.

### `BLPOP {list} {timeout}`

Return the name of the `{list}` and the first element in `{list}` and remove it if `{list}` has at least one element, otherwise wait for a value to be supplied for at most `{timeout}` many seconds (indefinitely if `{timeout}` is `0`) to proceed.

### `TYPE {key}`

Retrieve the type of the value corresponding to the `{key}` (`list`, `string`, or `stream`).

### `XADD {stream} {id} [{key} {value}]`

Append an entry to an existing `{stream}` or create a new `{stream}`, with the strictly increasing `{id}` timestamp that's either manually supplied or auto-generated. The entry's fields and their values are supplied by the `{key}`s and `{value}`s.

### `XRANGE {stream} {start} {end}`

Retrieve entries in the `{stream}` with an ID timestamp that's between the `{start}` and `{end}` timestamp-sequence inclusive bounds and display them as nested arrays. It starts from the stream's first entry if `{start}` is `-`, and ends at the last entry if `{end}` is `+`.