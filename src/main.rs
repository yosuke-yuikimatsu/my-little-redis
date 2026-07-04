use std::{
    collections::HashMap,
    fmt::{Display, format},
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    sync::{Arc, Condvar, Mutex},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
    u64, vec,
};

use my_little_redis::QuickList;

const MAX_BUFFER: usize = 512 * 1024 * 1024;
const MAX_ARRAY_LEN: usize = 1024 * 1024;

// Contract : redis-cli sends only Array of Bulk Strings
struct CLIRequest {
    command: String,
    args: Option<Vec<RespValue>>,
}

enum RespValue {
    SimpleString(String),
    BulkString(Option<String>),
    Error(String),
    Integer(i64),
    Array(Option<Vec<RespValue>>),
}

#[derive(Debug)]
enum ParseError {
    Incomplete,
    Protocol(String),
    InvalidLength(String),
    Utf8,
    UnknownType(u8),
}

impl Display for ParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ParseError::Incomplete => {
                write!(f, "Error : Incomplete command input")
            }
            ParseError::Protocol(value) => {
                write!(f, "Error : Violation of RESP2 Contract - {}", value)
            }
            ParseError::UnknownType(value) => {
                write!(f, "Error : Unknwown data type - {}", *value as char)
            }
            ParseError::Utf8 => {
                write!(f, "Error : Failed to parse request to Utf8")
            }
            ParseError::InvalidLength(value) => {
                write!(f, "Error : Invalid length of data type - {value}")
            }
        }
    }
}

impl RespValue {
    fn wrongtype() -> RespValue {
        RespValue::Error("WRONGTYPE Operation against a key holding the wrong kind of value".into())
    }

    fn wrong_args() -> RespValue {
        RespValue::Error("No arguments found".into())
    }

    fn syntax() -> RespValue {
        RespValue::Error("syntax error".into())
    }
}

impl std::fmt::Display for RespValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RespValue::SimpleString(value) => {
                write!(f, "+{}\r\n", value)
            }
            RespValue::BulkString(s) => match s {
                None => write!(f, "$-1\r\n"),
                Some(value) => write!(f, "${}\r\n{}\r\n", value.len(), value),
            },
            RespValue::Error(value) => {
                write!(f, "-{}\r\n", value)
            }
            RespValue::Integer(value) => {
                write!(f, ":{}\r\n", value)
            }
            RespValue::Array(value) => match value {
                None => write!(f, "*-1\r\n"),
                Some(value) => {
                    write!(f, "*{}\r\n", value.len())?;
                    for elem in value {
                        elem.fmt(f)?;
                    }
                    Ok(())
                }
            },
        }
    }
}

struct Parser {
    pos: usize,
}

impl Parser {
    pub fn new() -> Self {
        Self { pos: 0 }
    }

    pub fn parse_value(&mut self, buf: &[u8]) -> Result<RespValue, ParseError> {
        let value_type = *buf.get(self.pos).ok_or(ParseError::Incomplete)?;
        match value_type {
            b'*' => {
                self.pos += 1;
                let prefix = self.read_line(buf)?;
                let len: i64 = prefix.parse().or(Err(ParseError::InvalidLength(format!(
                    "Invalid length of array - {prefix}"
                ))))?;

                if len == -1 {
                    return Ok(RespValue::Array(None));
                }

                if len > MAX_ARRAY_LEN as i64 {
                    return Err(ParseError::Protocol(format!("array too long - {len}")));
                }

                let mut result = Vec::with_capacity(len as usize);
                for _ in 0..len as usize {
                    result.push(self.parse_value(buf)?);
                }

                Ok(RespValue::Array(Some(result)))
            }

            b':' => {
                self.pos += 1;
                let prefix = self.read_line(buf)?;
                let integer: i64 = prefix.parse().or(Err(ParseError::Protocol(format!(
                    "Invalid integer input - {prefix}"
                ))))?;

                Ok(RespValue::Integer(integer))
            }

            b'+' => {
                self.pos += 1;
                let prefix = self.read_line(buf)?;

                Ok(RespValue::SimpleString(prefix))
            }

            b'$' => {
                self.pos += 1;
                let prefix = self.read_line(buf)?;
                let len: i64 = prefix.parse().or(Err(ParseError::InvalidLength(format!(
                    "Invalid length of array - {prefix}"
                ))))?;

                if len == -1 {
                    return Ok(RespValue::BulkString(None));
                }

                let string = self.read_n_bytes(len as usize, buf)?;

                Ok(RespValue::BulkString(Some(string)))
            }

            b'-' => {
                self.pos += 1;
                Ok(RespValue::Error(self.read_line(buf)?))
            }

            byte => Err(ParseError::UnknownType(byte)),
        }
    }

    fn read_line(&mut self, buf: &[u8]) -> Result<String, ParseError> {
        let mut cursor = self.pos;
        while cursor + 1 < buf.len() && !(buf[cursor] == b'\r' && buf[cursor + 1] == b'\n') {
            cursor += 1;
        }

        if cursor + 1 >= buf.len() {
            return Err(ParseError::Incomplete);
        }

        let result = std::str::from_utf8(&buf[self.pos..cursor]).or(Err(ParseError::Utf8))?;
        self.pos = cursor + 2;

        Ok(String::from(result))
    }

    fn read_n_bytes(&mut self, n: usize, buf: &[u8]) -> Result<String, ParseError> {
        let available = buf.len() - self.pos;

        if available < n {
            return Err(ParseError::Incomplete);
        }

        if self.pos + n + 1 >= buf.len()
            || !(buf[self.pos + n] == b'\r' && buf[self.pos + n + 1] == b'\n')
        {
            return Err(ParseError::Protocol("Missing CRLF after bulk body".into()));
        }

        let result = std::str::from_utf8(&buf[self.pos..self.pos + n]).or(Err(ParseError::Utf8))?;
        self.pos += n + 2;
        Ok(String::from(result))
    }
}

fn parse_resp_command(command: RespValue) -> Result<CLIRequest, String> {
    let values = match command {
        RespValue::Array(Some(a)) => a,
        RespValue::Array(None) => return Err(String::from("No command found")),
        other => {
            return Err(format!(
                "Incorrect command input type. Expected Array. Found - {}",
                other
            ));
        }
    };

    let mut iter = values.into_iter();
    let command = match iter.next() {
        Some(RespValue::BulkString(Some(s))) | Some(RespValue::SimpleString(s)) => s,
        Some(RespValue::BulkString(None)) => {
            return Err(String::from("Encountered empty BulkString as a command"));
        }
        Some(other) => {
            return Err(format!(
                "Incorrect command type. Expected BulkString or SimpleString. Found - {other}"
            ));
        }
        None => return Err(String::from("No command found")),
    };

    let command = command.to_ascii_uppercase();

    let args = iter.collect::<Vec<RespValue>>();
    let args: Option<Vec<RespValue>> = match args.is_empty() {
        true => None,
        false => Some(args),
    };

    Ok(CLIRequest { command, args })
}

struct StreamId {
    ms: u64,
    seq: u64,
}

impl PartialEq for StreamId {
    fn eq(&self, other: &Self) -> bool {
        self.ms == other.ms && self.seq == other.seq
    }
}

impl PartialOrd for StreamId {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Eq for StreamId {}

impl Ord for StreamId {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        if self.ms == other.ms {
            return self.seq.cmp(&other.seq);
        }

        self.ms.cmp(&other.ms)
    }
}

struct StreamEntry {
    id: StreamId,
    fields: Vec<(String, String)>,
}

enum Value {
    Str(String),
    List(QuickList),
    Stream(Vec<StreamEntry>),
}

struct Entry {
    value: Value,
    expires_at: Option<Instant>,
}

struct Redis {
    values: HashMap<String, Entry>,
}

impl Redis {
    fn get_live(&mut self, list_name: &str) -> Option<&Entry> {
        let expired = self
            .values
            .get(list_name)
            .and_then(|e| e.expires_at)
            .is_some_and(|d| Instant::now() >= d);
        if expired {
            self.values.remove(list_name);
            return None;
        }
        self.values.get(list_name)
    }

    fn get_live_mut(&mut self, list_name: &str) -> Option<&mut Entry> {
        let expired = self
            .values
            .get(list_name)
            .and_then(|e| e.expires_at)
            .is_some_and(|d| Instant::now() >= d);
        if expired {
            self.values.remove(list_name);
            return None;
        }
        self.values.get_mut(list_name)
    }

    fn process_request(&mut self, request: CLIRequest) -> RespValue {
        match request.command.as_str() {
            "PING" => match request.args {
                None => RespValue::SimpleString(String::from("PONG")),
                Some(args) => {
                    if args.len() != 1 {
                        return RespValue::Error(format!(
                            "Wrong number of arguments. Expected 1. Found - {}",
                            args.len()
                        ));
                    }

                    match args.into_iter().next() {
                        None => {
                            RespValue::Error(String::from("Empty BulkString found as argument"))
                        }
                        Some(RespValue::BulkString(s)) => RespValue::BulkString(s),
                        _ => RespValue::Error(String::from(
                            "Incorrect argument type. Only BulkStrings are accepted",
                        )),
                    }
                }
            },

            "ECHO" => match request.args {
                None => RespValue::wrong_args(),
                Some(args) => {
                    if args.len() != 1 {
                        return RespValue::Error(format!(
                            "Wrong number of arguments. Expected 1. Found - {}",
                            args.len()
                        ));
                    }
                    match args.into_iter().next() {
                        None => RespValue::Error(String::from("No argument provided")),
                        Some(RespValue::BulkString(s)) => RespValue::BulkString(s),
                        _ => RespValue::Error(String::from(
                            "Incorrect argument type. Only BulkStrings are accepted",
                        )),
                    }
                }
            },

            "SET" => match request.args {
                None => RespValue::wrong_args(),
                Some(args) => {
                    let mut args = args.into_iter();
                    let key = args.next();
                    let value = args.next();

                    let (key, value) = match (key, value) {
                        (Some(k), Some(v)) => (k, v),
                        (None, Some(_)) => {
                            return RespValue::Error(String::from("No key found"));
                        }
                        (Some(_), None) => {
                            return RespValue::Error(String::from("No value found"));
                        }
                        (None, None) => {
                            return RespValue::Error(String::from("Both key and value not found"));
                        }
                    };

                    let (key, value) = match (key, value) {
                        (RespValue::BulkString(Some(k)), RespValue::BulkString(Some(v))) => {
                            (k, v)
                            // self.values.insert(k, v);
                            // return RespValue::SimpleString(String::from("OK"));
                        }
                        (RespValue::BulkString(_), RespValue::BulkString(_)) => {
                            return RespValue::Error(String::from(
                                "Found null BulkString as key or value",
                            ));
                        }
                        _ => {
                            return RespValue::Error(String::from("Incorrect key or value type"));
                        }
                    };

                    let mut expires_at: Option<Instant> = None;

                    while let Some(arg) = args.next() {
                        let opt = match arg {
                            RespValue::BulkString(Some(s)) => s.to_ascii_uppercase(),
                            _ => return RespValue::syntax(),
                        };

                        match opt.as_str() {
                            "EX" | "PX" => {
                                if expires_at.is_some() {
                                    return RespValue::syntax();
                                }

                                let duration: u64 = match args.next() {
                                    Some(RespValue::BulkString(Some(s))) => match s.parse() {
                                        Ok(0) | Err(_) => {
                                            return RespValue::Error(
                                                "invalid duration time".into(),
                                            );
                                        }
                                        Ok(n) => n,
                                    },
                                    _ => return RespValue::syntax(),
                                };

                                expires_at = match opt.as_str() {
                                    "EX" => Some(Instant::now() + Duration::from_secs(duration)),
                                    "PX" => Some(Instant::now() + Duration::from_millis(duration)),
                                    _ => unreachable!(),
                                };
                            }

                            _ => {
                                return RespValue::Error("Unsupported flag".into());
                            }
                        }
                    }
                    self.values.insert(
                        key,
                        Entry {
                            value: Value::Str(value),
                            expires_at,
                        },
                    );
                    RespValue::SimpleString("OK".into())
                }
            },

            "GET" => match request.args {
                None => RespValue::wrong_args(),
                Some(args) => {
                    let mut args = args.into_iter();
                    let key = args.next();

                    match key {
                        None => RespValue::Error(String::from("No key found")),
                        Some(RespValue::BulkString(Some(k))) => match self.get_live(&k) {
                            None => RespValue::BulkString(None),
                            Some(entry) => {
                                let value = match &entry.value {
                                    Value::Str(value) => value,
                                    _ => return RespValue::Error("WRONGTYPE Operation against a key holding the wrong kind of value".into())
                                };

                                RespValue::BulkString(Some(value.clone()))
                            }
                        },
                        _ => RespValue::Error(String::from("Incorrect key type")),
                    }
                }
            },
            "RPUSH" => match request.args {
                None => RespValue::wrong_args(),
                Some(args) => {
                    let mut args = args.into_iter();
                    let list_name = match args.next() {
                            None => return RespValue::Error("No list name found".into()),
                            Some(RespValue::BulkString(Some(s))) | Some(RespValue::SimpleString(s)) => s,
                            _ => return RespValue::Error("Incorrect list name type. Expected non-null BulkString or SimpleString".into()),
                        };
                    let mut new_elems = Vec::new();
                    for elem in args {
                        match elem {
                            RespValue::BulkString(Some(s)) | RespValue::SimpleString(s) => {
                                new_elems.push(s)
                            }
                            RespValue::BulkString(None) => {
                                return RespValue::syntax();
                            }
                            _ => {
                                return RespValue::syntax();
                            }
                        }
                    }

                    if new_elems.is_empty() {
                        return RespValue::Error(
                            "ERR wrong number of arguments for 'rpush' command".into(),
                        );
                    }

                    match self.get_live_mut(&list_name) {
                        None => {
                            let new_elems_len = new_elems.len() as i64;
                            self.values.insert(
                                list_name,
                                Entry {
                                    value: Value::List(QuickList::from_vec(new_elems)),
                                    expires_at: None,
                                },
                            );

                            RespValue::Integer(new_elems_len)
                        }

                        Some(Entry {
                            value: Value::List(list),
                            expires_at: _,
                        }) => {
                            list.extend_back(new_elems);
                            RespValue::Integer(list.len() as i64)
                        }
                        _ => RespValue::wrongtype(),
                    }
                }
            },

            "LPUSH" => match request.args {
                None => RespValue::wrong_args(),
                Some(args) => {
                    let mut args = args.into_iter();
                    let list_name = match args.next() {
                            None => return RespValue::Error("No list name found".into()),
                            Some(RespValue::BulkString(Some(s))) | Some(RespValue::SimpleString(s)) => s,
                            _ => return RespValue::Error("Incorrect list name type. Expected non-null BulkString or SimpleString".into()),
                        };

                    let mut new_elems: Vec<String> = Vec::new();

                    for elem in args {
                        match elem {
                            RespValue::BulkString(Some(value)) | RespValue::SimpleString(value) => {
                                new_elems.push(value);
                            }
                            RespValue::BulkString(None) => {
                                return RespValue::syntax();
                            }
                            _ => {
                                return RespValue::syntax();
                            }
                        }
                    }

                    if new_elems.is_empty() {
                        return RespValue::Error(
                            "ERR wrong number of arguments for 'lpush' command".into(),
                        );
                    }

                    let len = new_elems.len() as i64;

                    match self.get_live_mut(&list_name) {
                        None => {
                            new_elems.reverse();
                            self.values.insert(
                                list_name,
                                Entry {
                                    value: Value::List(QuickList::from_vec(new_elems)),
                                    expires_at: None,
                                },
                            );
                            RespValue::Integer(len)
                        }

                        Some(Entry {
                            value: Value::List(list),
                            expires_at: _,
                        }) => {
                            list.extend_front(new_elems);
                            RespValue::Integer(list.len() as i64)
                        }
                        _ => RespValue::wrongtype(),
                    }
                }
            },

            "LLEN" => match request.args {
                None => RespValue::wrong_args(),
                Some(args) => {
                    let mut args = args.into_iter();
                    let list_name = match args.next() {
                            None => return RespValue::Error("No list name found".into()),
                            Some(RespValue::BulkString(Some(s))) | Some(RespValue::SimpleString(s)) => s,
                            _ => return RespValue::Error("Incorrect list name value type. Expected non-null BulkString or SimpleString".into())
                        };

                    if args.next().is_some() {
                        return RespValue::syntax();
                    }

                    match self.get_live(&list_name) {
                        None => RespValue::Integer(0),
                        Some(Entry {
                            value: Value::List(list),
                            expires_at: _,
                        }) => RespValue::Integer(list.len() as i64),
                        _ => RespValue::wrongtype(),
                    }
                }
            },

            "TYPE" => match request.args {
                None => RespValue::Error("No arguments found for TYPE command".into()),
                Some(args) => {
                    let mut args = args.into_iter();
                    let key = match args.next() {
                        None => return RespValue::syntax(),
                        Some(RespValue::BulkString(Some(s))) | Some(RespValue::SimpleString(s)) => {
                            s
                        }
                        _ => return RespValue::wrongtype(),
                    };

                    if args.next().is_some() {
                        return RespValue::syntax();
                    }

                    match self.get_live(&key) {
                        None => RespValue::SimpleString("none".into()),
                        Some(Entry {
                            value: Value::Str(_),
                            expires_at: _,
                        }) => RespValue::SimpleString("string".into()),
                        Some(Entry {
                            value: Value::List(_),
                            expires_at: _,
                        }) => RespValue::SimpleString("list".into()),
                        Some(Entry {
                            value: Value::Stream(_),
                            expires_at: _,
                        }) => RespValue::SimpleString("stream".into()),
                    }
                }
            },

            "CLIENT" => RespValue::SimpleString("OK".into()),
            "COMMAND" => RespValue::Array(Some(vec![])),
            "HELLO" => {
                // RESP2: map как flat-массив [key, value, key, value, ...]
                RespValue::Array(Some(vec![
                    RespValue::BulkString(Some("server".into())),
                    RespValue::BulkString(Some("redis".into())),
                    RespValue::BulkString(Some("version".into())),
                    RespValue::BulkString(Some("7.0.0".into())),
                    RespValue::BulkString(Some("proto".into())),
                    RespValue::Integer(2),
                    RespValue::BulkString(Some("mode".into())),
                    RespValue::BulkString(Some("standalone".into())),
                    RespValue::BulkString(Some("role".into())),
                    RespValue::BulkString(Some("master".into())),
                ]))
            }

            "LPOP" => match request.args {
                None => RespValue::wrong_args(),
                Some(args) => {
                    let mut args = args.into_iter();
                    let list_name = match args.next() {
                            None => return RespValue::Error("No list name found".into()),
                            Some(RespValue::BulkString(Some(s))) | Some(RespValue::SimpleString(s)) => s,
                            _ => return RespValue::Error("Incorrect list name value type. Expected non-null BulkString or SimpleString".into())
                        };

                    let count : Option<usize> = match args.next() {
                            None => None,
                            Some(RespValue::BulkString(Some(s))) | Some(RespValue::SimpleString(s)) => {
                                match s.parse() {
                                    Ok(val) => Some(val),
                                    Err(_) => return RespValue::Error("Failed to parse count to usize. Count must be a positive integer".into())

                                }
                            },
                            _ => return RespValue::Error("Incorrect count value type. Expected non-null BulkString or SimpleString".into()) 
                        };

                    let mut now_empty = false;

                    let mut popped = match self.get_live_mut(&list_name) {
                        None => {
                            if count.is_some() {
                                return RespValue::Array(None);
                            }
                            return RespValue::BulkString(None);
                        }

                        Some(Entry {
                            value: Value::List(list),
                            expires_at: _,
                        }) => {
                            let count_unwrapped = count.unwrap_or(1).min(list.len());
                            let popped: Vec<RespValue> = list
                                .pop_front(count_unwrapped)
                                .into_iter()
                                .map(|elem| RespValue::BulkString(Some(elem)))
                                .collect();
                            if list.is_empty() {
                                now_empty = true;
                            }
                            popped
                        }

                        _ => return RespValue::wrongtype(),
                    };

                    if now_empty {
                        self.values.remove(&list_name);
                    }

                    if count.is_some() {
                        RespValue::Array(Some(popped))
                    } else {
                        popped.pop().unwrap()
                    }
                }
            },

            "LRANGE" => {
                let mut args = match request.args {
                    None => return RespValue::Error("No arguments for LRANGE found".into()),
                    Some(args) => args.into_iter(),
                };

                let (list_name, start, stop) = match (args.next(), args.next(), args.next()) {
                    (Some(RespValue::BulkString(Some(list_name))), Some(RespValue::BulkString(Some(start))), Some(RespValue::BulkString(Some(stop)))) => (list_name, start, stop),
                    (None, _ , _) => return RespValue::Error("syntax error : no arguments found".into()),
                    (_, None, _) => return RespValue::Error("syntax error : missing start and stop arguments".into()),
                    (_, _ , None) => return RespValue::Error("syntax error :  missing stop value".into()),
                    _ => return RespValue::Error("syntax error : Incorrect argument type. Only non-null BulkStrings are accepted".into())

                };

                if args.next().is_some() {
                    return RespValue::Error(
                        "syntax error : found more than three arguments".into(),
                    );
                }
                let (start, stop) =
                    match (start.parse::<i64>(), stop.parse::<i64>()) {
                        (Ok(start), Ok(stop)) => (start, stop),
                        _ => return RespValue::Error(
                            "start or stop argument cannot be parsed to valid list index number"
                                .into(),
                        ),
                    };
                match self.get_live(&list_name) {
                    None => RespValue::Array(Some(vec![])),
                    Some(Entry {
                        value: Value::List(list),
                        expires_at: _,
                    }) => {
                        let len = list.len() as i64;
                        let start = if start < 0 {
                            (start + len).max(0)
                        } else {
                            start
                        };
                        let stop = if stop < 0 { stop + len } else { stop };
                        if start >= len || start > stop || stop < 0 {
                            return RespValue::Array(Some(vec![]));
                        }
                        let start = start as usize;
                        let stop = (stop.min(len - 1)) as usize;
                        RespValue::Array(Some(
                            list.range(start, stop)
                                .map(|elem| RespValue::BulkString(Some(elem.clone())))
                                .collect(),
                        ))
                    }
                    _ => RespValue::Error(
                        "WRONGTYPE Operation against a key holding the wrong kind of value".into(),
                    ),
                }
            }

            "XADD" => match request.args {
                None => RespValue::Error("No arguments for XADD command found".into()),
                Some(args) => {
                    if args.is_empty() || !args.len().is_multiple_of(2) {
                        return RespValue::Error(
                            "ERR wrong number of arguments for XADD command".into(),
                        );
                    }
                    let mut args = args.into_iter();
                    let (key, id) = match (args.next(), args.next()) {
                        (None, _) | (_, None) => return RespValue::syntax(),
                        (
                            Some(RespValue::BulkString(Some(key))),
                            Some(RespValue::BulkString(Some(id))),
                        ) => (key, id),
                        _ => return RespValue::wrongtype(),
                    };

                    let mut fields: Vec<(String, String)> = Vec::new();
                    while let (
                        Some(RespValue::BulkString(Some(name))),
                        Some(RespValue::BulkString(Some(val))),
                    ) = (args.next(), args.next())
                    {
                        fields.push((name, val));
                    }
                    if args.next().is_some() || fields.is_empty() {
                        return RespValue::syntax();
                    }

                    let true_id: String;

                    match self.get_live_mut(&key) {
                        None => {
                            let stream_id = match Redis::form_stream_id(&id, None) {
                                Err(e) => return e,
                                Ok(val) => val,
                            };
                            true_id = format!("{}-{}", stream_id.ms, stream_id.seq);
                            let stream_entry = StreamEntry {
                                fields,
                                id: stream_id,
                            };
                            if stream_entry.id <= (StreamId { ms: 0, seq: 0 }) {
                                return RespValue::Error(
                                    "ERR The ID specified in XADD must be greater than 0-0".into(),
                                );
                            }

                            self.values.insert(
                                key,
                                Entry {
                                    value: Value::Stream(vec![stream_entry]),
                                    expires_at: None,
                                },
                            );
                        }
                        Some(Entry {
                            value: Value::Stream(st),
                            expires_at: _,
                        }) => {
                            let last_val = st.last().unwrap();
                            let stream_id = match Redis::form_stream_id(&id, Some(last_val)) {
                                Err(e) => return e,
                                Ok(val) => val,
                            };
                            true_id = format!("{}-{}", stream_id.ms, stream_id.seq);
                            let stream_entry = StreamEntry {
                                fields,
                                id: stream_id,
                            };
                            if stream_entry.id <= st.last().unwrap().id {
                                return RespValue::Error("ERR The ID specified in XADD is equal or smaller than the target stream top item".into());
                            }
                            st.push(stream_entry);
                        }

                        _ => return RespValue::wrongtype(),
                    }

                    RespValue::BulkString(Some(true_id))
                }
            },

            "XRANGE" => {
                let mut args = match request.args {
                    None => return RespValue::Error("No arguments for XRANGE found".into()),
                    Some(args) => args.into_iter(),
                };

                let (list_name, start, stop) = match (args.next(), args.next(), args.next()) {
                    (Some(RespValue::BulkString(Some(list_name))), Some(RespValue::BulkString(Some(start))), Some(RespValue::BulkString(Some(stop)))) => (list_name, start, stop),
                    (None, _ , _) => return RespValue::Error("syntax error : no arguments found".into()),
                    (_, None, _) => return RespValue::Error("syntax error : missing start and stop arguments".into()),
                    (_, _ , None) => return RespValue::Error("syntax error :  missing stop value".into()),
                    _ => return RespValue::Error("syntax error : Incorrect argument type. Only non-null BulkStrings are accepted".into())

                };

                if args.next().is_some() {
                    return RespValue::Error(
                        "syntax error : found more than three arguments".into(),
                    );
                }

                let (start, stop) = match (
                    Redis::parse_stream_id(&start),
                    Redis::parse_stream_id(&stop),
                ) {
                    (Ok((start_ms, start_seq)), Ok((stop_ms, stop_seq))) => (
                        StreamId {
                            ms: start_ms,
                            seq: start_seq.unwrap_or(0),
                        },
                        StreamId {
                            ms: stop_ms,
                            seq: stop_seq.unwrap_or(u64::MAX),
                        },
                    ),
                    _ => return RespValue::syntax(),
                };

                if start > stop {
                    return RespValue::Array(Some(vec![]));
                }

                match self.get_live(&list_name) {
                    None => RespValue::Array(Some(vec![])),
                    Some(Entry {
                        value: Value::Stream(st),
                        expires_at: _,
                    }) => {
                        let start_idx = st.partition_point(|elem| elem.id < start);
                        let stop_idx = st.partition_point(|elem| elem.id <= stop);
                        let mut result: Vec<RespValue> = Vec::new();
                        for elem in &st[start_idx..stop_idx] {
                            let mut tmp = Vec::new();
                            for (key, val) in &elem.fields {
                                tmp.push(RespValue::BulkString(Some(key.clone())));
                                tmp.push(RespValue::BulkString(Some(val.clone())));
                            }
                            result.push(RespValue::Array(Some(vec![
                                RespValue::BulkString(Some(format!(
                                    "{}-{}",
                                    elem.id.ms, elem.id.seq
                                ))),
                                RespValue::Array(Some(tmp)),
                            ])));
                        }

                        RespValue::Array(Some(result))
                    }

                    _ => RespValue::Error(
                        "WRONGTYPE Operation against a key holding the wrong kind of value".into(),
                    ),
                }
            }

            _ => RespValue::Error(String::from("Unknown command")),
        }
    }

    fn parse_stream_id(id: &str) -> Result<(u64, Option<u64>), RespValue> {
        if id == "-" {
            return Ok((0, Some(0)));
        }
        if id == "+" {
            return Ok((u64::MAX, Some(u64::MAX)));
        }
        match id.split_once('-') {
            None => match id.parse::<u64>() {
                Ok(val) => Ok((val, None)),
                Err(_) => Err(RespValue::syntax()),
            },
            Some((ms, seq)) => match (ms.parse::<u64>(), seq.parse::<u64>()) {
                (Ok(ms), Ok(seq)) => Ok((ms, Some(seq))),
                _ => Err(RespValue::syntax()),
            },
        }
    }

    fn form_stream_id(id: &str, last_val: Option<&StreamEntry>) -> Result<StreamId, RespValue> {
        match id.split_once('-') {
            None if id == "*" => {
                let ms = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .expect("UNIX_EPOCH is not working")
                    .as_millis() as u64;

                match last_val {
                    None => {
                        if ms == 0 {
                            Ok(StreamId { ms, seq: 1 })
                        } else {
                            Ok(StreamId { ms, seq: 0 })
                        }
                    }
                    Some(last_val) => {
                        if ms == last_val.id.ms {
                            Ok(StreamId {
                                ms,
                                seq: last_val.id.seq + 1,
                            })
                        } else {
                            Ok(StreamId { ms, seq: 0 })
                        }
                    }
                }
            }

            Some((ms, "*")) => {
                let ms = match ms.parse::<u64>() {
                    Ok(ms) => ms,
                    Err(_) => return Err(RespValue::syntax()),
                };
                match last_val {
                    None => {
                        if ms == 0 {
                            Ok(StreamId { ms, seq: 1 })
                        } else {
                            Ok(StreamId { ms, seq: 0 })
                        }
                    }
                    Some(last_val) => {
                        if ms == last_val.id.ms {
                            Ok(StreamId {
                                ms,
                                seq: last_val.id.seq + 1,
                            })
                        } else {
                            Ok(StreamId { ms, seq: 0 })
                        }
                    }
                }
            }
            Some((ms, seq)) => match (ms.parse::<u64>(), seq.parse::<u64>()) {
                (Ok(ms), Ok(seq)) => Ok(StreamId { ms, seq }),
                _ => Err(RespValue::syntax()),
            },
            _ => Err(RespValue::syntax()),
        }
    }

    fn try_lpop_one(&mut self, key: &String) -> RespValue {
        let result;
        let mut now_empty = false;
        match self.get_live_mut(key) {
            None => result = RespValue::BulkString(None),
            Some(Entry {
                value: Value::List(list),
                expires_at: _,
            }) => {
                if list.is_empty() {
                    result = RespValue::BulkString(None);
                    now_empty = true
                } else {
                    result = RespValue::BulkString(Some(list.pop_front(1).pop().unwrap()));
                    if list.is_empty() {
                        now_empty = true;
                    }
                }
            }
            _ => return RespValue::wrongtype(),
        }

        if now_empty {
            self.values.remove(key);
        }

        result
    }
}

fn handle_blpop(store: &Arc<(Mutex<Redis>, Condvar)>, request: CLIRequest) -> RespValue {
    match request.args {
        None => RespValue::Error("No arguments for BLPOP found".into()),
        Some(args) => {
            let mut args = args.into_iter();
            let list_name = match args.next() {
                None => return RespValue::Error("syntax error : no list name found".into()),
                Some(RespValue::BulkString(Some(s))) | Some(RespValue::SimpleString(s)) => s,
                _ => return RespValue::wrongtype(),
            };

            let duration = match args.next() {
                None => return RespValue::syntax(),
                Some(RespValue::BulkString(Some(s))) | Some(RespValue::SimpleString(s)) => {
                    match s.parse::<f64>() {
                        Ok(res) => res,
                        Err(_) => return RespValue::syntax(),
                    }
                }
                _ => return RespValue::wrongtype(),
            };

            if duration < 0.0 {
                return RespValue::Error("ERR timeout is negative".into());
            }

            let deadline = if duration.eq(&0.0) {
                None
            } else {
                Some(Instant::now() + Duration::from_secs_f64(duration))
            };
            let (lock, condvar) = &**store;

            let mut redis = lock.lock().unwrap_or_else(|p| p.into_inner());
            loop {
                match redis.try_lpop_one(&list_name) {
                    RespValue::Error(e) => return RespValue::Error(e),
                    RespValue::BulkString(Some(val)) => {
                        return RespValue::Array(Some(vec![
                            RespValue::BulkString(Some(list_name)),
                            RespValue::BulkString(Some(val)),
                        ]));
                    }
                    RespValue::BulkString(None) => match deadline {
                        None => {
                            redis = condvar.wait(redis).unwrap_or_else(|p| p.into_inner());
                        }
                        Some(d) => {
                            let now = Instant::now();
                            if now >= d {
                                return RespValue::Array(None);
                            }
                            let (g, to) =
                                condvar.wait_timeout(redis, d - now).unwrap_or_else(|p| {
                                    let (g, t) = p.into_inner();
                                    (g, t)
                                });
                            redis = g;
                            if to.timed_out() {
                                if let RespValue::BulkString(Some(val)) =
                                    redis.try_lpop_one(&list_name)
                                {
                                    return RespValue::Array(Some(vec![
                                        RespValue::BulkString(Some(list_name)),
                                        RespValue::BulkString(Some(val)),
                                    ]));
                                }

                                return RespValue::Array(None);
                            }
                        }
                    },

                    _ => unreachable!(),
                }
            }
        }
    }
}

fn handle_request(mut stream: TcpStream, store: Arc<(Mutex<Redis>, Condvar)>) {
    let mut buf = [0; 1024];
    let mut acc = Vec::new();
    loop {
        let bytes_read = match stream.read(&mut buf) {
            Ok(0) => {
                println!("Connection closed");
                break;
            }
            Ok(n) => n,
            Err(_) => {
                eprintln!("Failed to read from client");
                break;
            }
        };

        println!("Bytes read : {}", bytes_read);

        acc.extend_from_slice(&buf[..bytes_read]);
        if acc.len() > MAX_BUFFER {
            eprintln!("Buffer limit exceeded, closing connection");
            break;
        }
        loop {
            let mut parser = Parser::new();
            let parsed_resp = match parser.parse_value(&acc) {
                Ok(value) => {
                    acc.drain(..parser.pos);
                    value
                }
                Err(ParseError::Incomplete) => break,
                Err(e) => {
                    acc.clear();
                    if stream
                        .write_all(
                            format!("{}", RespValue::Error(String::from("Bad Request"))).as_bytes(),
                        )
                        .is_err()
                    {
                        return;
                    }
                    eprintln!("{e}");
                    break;
                }
            };
            let request = match parse_resp_command(parsed_resp) {
                Ok(value) => value,
                Err(s) => {
                    eprintln!("Failed to parse command - {s}");
                    continue;
                }
            };

            let command = request.command.clone();

            let response = if command == "BLPOP" {
                handle_blpop(&store, request)
            } else {
                let (lock, condvar) = &*store;
                let mut redis = match lock.lock() {
                    Ok(redis) => redis,
                    Err(poisoned) => {
                        eprintln!("Poisoned Mutex");
                        poisoned.into_inner()
                    }
                };

                let result = redis.process_request(request);
                if command == "LPUSH" || command == "RPUSH" {
                    condvar.notify_all();
                }
                result
            };
            if stream.write_all(format!("{response}").as_bytes()).is_err() {
                eprintln!("Failed to write response");
                return;
            }

            if stream.flush().is_err() {
                eprintln!("Failed to flush response");
                return;
            }
        }
    }
}

fn main() {
    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();
    println!("Listening for new connections...");

    let store = Arc::new((
        Mutex::new(Redis {
            values: HashMap::new(),
        }),
        Condvar::new(),
    ));
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                println!("Accepted new connection!");
                let store = Arc::clone(&store);
                let _handle = thread::spawn(move || handle_request(stream, store));
            }
            Err(_) => continue,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_simple_string() {
        let mut p = Parser::new();
        let v = p.parse_value(b"+OK\r\n").unwrap();
        assert!(matches!(v, RespValue::SimpleString(s) if s == "OK"));
    }

    #[test]
    fn parse_incomplete_bulk() {
        let mut p = Parser::new();
        // тело оборвано — должен быть Incomplete
        assert!(matches!(
            p.parse_value(b"$5\r\nhel"),
            Err(ParseError::Incomplete)
        ));
    }

    #[test]
    fn parse_bulk_with_internal_crlf() {
        // bulk бинарно-безопасна: 7 байт "ab\r\ncd" + 1... проверь, что длина уважается
        let mut p = Parser::new();
        let v = p.parse_value(b"$6\r\nab\r\ncd\r\n").unwrap();
        assert!(matches!(v, RespValue::BulkString(Some(s)) if s == "ab\r\ncd"));
    }

    #[test]
    fn set_get_roundtrip() {
        let mut r = Redis {
            values: HashMap::new(),
        };
        let set = CLIRequest {
            command: "SET".into(),
            args: Some(vec![
                RespValue::BulkString(Some("k".into())),
                RespValue::BulkString(Some("v".into())),
            ]),
        };
        assert!(matches!(r.process_request(set), RespValue::SimpleString(s) if s == "OK"));

        let get = CLIRequest {
            command: "GET".into(),
            args: Some(vec![RespValue::BulkString(Some("k".into()))]),
        };
        assert!(matches!(r.process_request(get), RespValue::BulkString(Some(s)) if s == "v"));
    }

    #[test]
    fn get_wrongtype_on_list() {
        let mut r = Redis {
            values: HashMap::new(),
        };
        r.process_request(CLIRequest {
            command: "RPUSH".into(),
            args: Some(vec![
                RespValue::BulkString(Some("l".into())),
                RespValue::BulkString(Some("a".into())),
            ]),
        });
        let get = CLIRequest {
            command: "GET".into(),
            args: Some(vec![RespValue::BulkString(Some("l".into()))]),
        };
        assert!(matches!(r.process_request(get), RespValue::Error(e) if e.contains("WRONGTYPE")));
    }
}
