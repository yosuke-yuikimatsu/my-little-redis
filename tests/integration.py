#!/usr/bin/env python3
"""
Интеграционные тесты для my-little-redis.

Два уровня:
  - redis-py  : функциональные проверки (happy path, типы, TTL, WRONGTYPE).
                Заодно проверяет совместимость с настоящим клиентом.
  - сырые сокеты : то, что библиотека сформировать не может —
                   битый протокол, фрагментация, пайплайнинг.

Запуск:
    python3 -m venv .venv
    source .venv/bin/activate
    pip install redis
    python3 test_server.py [путь_к_бинарнику]

Если бинарник не указан, берётся ../target/debug/my-little-redis
(сервер собирается заранее: cargo build).
"""

import os
import socket
import subprocess
import sys
import time

import redis

HOST = "127.0.0.1"
PORT = 6379

passed = 0
failed = 0


# ----------------------------------------------------------------------
# инфраструктура
# ----------------------------------------------------------------------
def wait_for_port(host, port, timeout=10.0):
    """Ждём, пока сервер забиндит порт, вместо слепого sleep."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.5):
                return True
        except OSError:
            time.sleep(0.05)
    return False


def start_server(binary):
    proc = subprocess.Popen(
        [binary],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    if not wait_for_port(HOST, PORT):
        proc.terminate()
        proc.wait()
        raise RuntimeError("server did not start / bind port in time")
    return proc


def check(name, got, expected):
    global passed, failed
    if got == expected:
        passed += 1
        print(f"  ok   {name}")
    else:
        failed += 1
        print(f"  FAIL {name}")
        print(f"         expected: {expected!r}")
        print(f"         got:      {got!r}")


def check_true(name, cond):
    check(name, bool(cond), True)


# ----------------------------------------------------------------------
# сырой сокет: точные байты, фрагментация, мусор
# ----------------------------------------------------------------------
def conn():
    return socket.create_connection((HOST, PORT), timeout=2)


def recv_exact(sock, n, timeout=2.0):
    """Читаем ровно n байт (или сколько успеем до таймаута)."""
    sock.settimeout(timeout)
    out = b""
    try:
        while len(out) < n:
            chunk = sock.recv(n - len(out))
            if not chunk:
                break
            out += chunk
    except socket.timeout:
        pass
    return out


def resp_cmd(*parts):
    """Строим RESP-фрейм Array of BulkStrings из строк."""
    out = f"*{len(parts)}\r\n".encode()
    for p in parts:
        b = p.encode()
        out += f"${len(b)}\r\n".encode() + b + b"\r\n"
    return out


# ----------------------------------------------------------------------
# тесты через redis-py
# ----------------------------------------------------------------------
def test_functional():
    print("\n[redis-py functional]")
    r = redis.Redis(host=HOST, port=PORT, decode_responses=True,protocol=2)

    # PING
    check("PING", r.ping(), True)

    # SET / GET
    check("SET returns OK", r.set("k", "v"), True)
    check("GET existing", r.get("k"), "v")
    check("GET missing", r.get("nope"), None)

    # ECHO
    check("ECHO", r.echo("hey"), "hey")

    # перезапись
    r.set("k", "v2")
    check("overwrite", r.get("k"), "v2")

    # пустая строка vs nil — раздельны
    r.set("empty", "")
    check("empty string is not nil", r.get("empty"), "")
    check("missing is nil", r.get("absent"), None)

    # регистронезависимость команды, регистрозависимость ключа
    check("case-insensitive cmd", r.execute_command("sEt", "Case", "1"), True)
    check("key is case-sensitive", r.get("case"), None)
    check("key exact case", r.get("Case"), "1")

    # RPUSH возвращает длину, накапливает
    r.delete("mylist") if False else None  # DEL ещё не реализован — используем новый ключ
    check("RPUSH new", r.rpush("list_a", "a", "b", "c"), 3)
    check("RPUSH append", r.rpush("list_a", "d"), 4)

    # LPUSH: порядок обратный (каждый элемент в голову)
    check("LPUSH order", r.lpush("llist", "a", "b", "c"), 3)
    check("LPUSH result order", r.lrange("llist", 0, -1), ["c", "b", "a"])

    # LPUSH к существующему: новые перед старыми
    check("LPUSH prepend", r.lpush("llist", "x"), 4)
    check("LPUSH prepend order", r.lrange("llist", 0, -1), ["x", "c", "b", "a"])

    #LLEN

    # LLEN
    check("LLEN for existing list", r.llen("llist"), 4)
    check("LLEN for non-existing list", r.llen("non-existing-list"), 0)

    r.set("str_for_llen", "x")          
    try:
        r.llen("str_for_llen")
        check_true("LLEN on string -> WRONGTYPE", False)
    except redis.ResponseError as e:
        check_true("LLEN on string -> WRONGTYPE", "WRONGTYPE" in str(e))

    # смешанный RPUSH + LPUSH
    r.rpush("mix", "m")        # [m]
    r.lpush("mix", "l")        # [l, m]
    r.rpush("mix", "r")        # [l, m, r]
    check("mixed push order", r.lrange("mix", 0, -1), ["l", "m", "r"])

    # WRONGTYPE на строке
    r.set("str_lp", "x")
    try:
        r.lpush("str_lp", "a")
        check_true("LPUSH on string -> WRONGTYPE", False)
    except redis.ResponseError as e:
        check_true("LPUSH on string -> WRONGTYPE", "WRONGTYPE" in str(e))

    # арность: LPUSH без элементов
    try:
        r.execute_command("LPUSH", "nokey")
        check_true("LPUSH no elements -> error", False)
    except redis.ResponseError:
        check_true("LPUSH no elements -> error", True)

    # WRONGTYPE: GET по списку
    try:
        r.get("list_a")
        check_true("GET on list raises WRONGTYPE", False)
    except redis.ResponseError as e:
        check_true("GET on list raises WRONGTYPE", "WRONGTYPE" in str(e))

    # WRONGTYPE: RPUSH по строке
    r.set("str_key", "x")
    try:
        r.rpush("str_key", "a")
        check_true("RPUSH on string raises WRONGTYPE", False)
    except redis.ResponseError as e:
        check_true("RPUSH on string raises WRONGTYPE", "WRONGTYPE" in str(e))

    # в test_functional, после RPUSH-блока
    check("LRANGE full", r.lrange("list_a", 0, -1), ["a", "b", "c", "d"])
    check("LRANGE subrange", r.lrange("list_a", 1, 2), ["b", "c"])
    check("LRANGE negative", r.lrange("list_a", -2, -1), ["c", "d"])
    check("LRANGE out of range", r.lrange("list_a", 10, 20), [])
    check("LRANGE missing key", r.lrange("no_such_list", 0, -1), [])
    check("LRANGE start>stop", r.lrange("list_a", 3, 1), [])

    # WRONGTYPE на строке
    r.set("str_lr", "x")
    try:
        r.lrange("str_lr", 0, -1)
        check_true("LRANGE on string -> WRONGTYPE", False)
    except redis.ResponseError as e:
        check_true("LRANGE on string -> WRONGTYPE", "WRONGTYPE" in str(e))

    # ошибки опций SET
    for label, args in [
        ("SET EX 0", ("SET", "x", "y", "EX", "0")),
        ("SET EX+PX", ("SET", "x", "y", "EX", "5", "PX", "5")),
        ("SET EX abc", ("SET", "x", "y", "EX", "abc")),
        ("SET EX (no value)", ("SET", "x", "y", "EX")),
        ("SET unknown flag", ("SET", "x", "y", "FOO")),
    ]:
        try:
            r.execute_command(*args)
            check_true(f"{label} -> error", False)
        except redis.ResponseError:
            check_true(f"{label} -> error", True)
    # LPOP без count -> строка первого элемента
    r.rpush("poplist", "a", "b", "c", "d")
    check("LPOP single", r.lpop("poplist"), "a")

    # LPOP с count -> список
    check("LPOP count", r.lpop("poplist", 2), ["b", "c"])   # осталось [d]

    # LPOP последнего -> ключ удаляется
    check("LPOP last", r.lpop("poplist"), "d")
    check("LPOP emptied key removed", r.llen("poplist"), 0)  # если EXISTS есть; иначе llen==0

    # LPOP несуществующего -> nil (без count) / None
    check("LPOP missing", r.lpop("no_such"), None)

    # LPOP с count больше длины -> вернёт сколько есть
    r.rpush("plist2", "x", "y")
    check("LPOP count over len", r.lpop("plist2", 10), ["x", "y"])

    # LPOP count=1 возвращает МАССИВ из одного, а не голую строку
    r.rpush("form", "a", "b")
    check("LPOP count=1 is list", r.lpop("form", 1), ["a"])   # список, не "a"
    check("LPOP no-count is str", r.lpop("form"), "b")        # строка, не ["b"]

    # WRONGTYPE
    r.set("str_pop", "v")
    try:
        r.lpop("str_pop")
        check_true("LPOP on string -> WRONGTYPE", False)
    except redis.ResponseError as e:
        check_true("LPOP on string -> WRONGTYPE", "WRONGTYPE" in str(e))


    # большой список: заполняем > MAX_PER_NODE элементов, проверяем целостность
    big = [str(i) for i in range(300)]        # 300 > 128, несколько нод
    r.rpush("biglist", *big)
    check("big list llen", r.llen("biglist"), 300)
    check("big list full range", r.lrange("biglist", 0, -1), big)
    check("big list cross-node subrange", r.lrange("biglist", 100, 200), big[100:201])
    check("big list tail", r.lrange("biglist", -50, -1), big[-50:])

    # LPOP через границы нод
    check("big list lpop 150", r.lpop("biglist", 150), big[:150])
    check("big list after lpop", r.lrange("biglist", 0, -1), big[150:])
        


def test_ttl():
    print("\n[redis-py TTL]")
    r = redis.Redis(host=HOST, port=PORT, decode_responses=True,protocol=2)

    # PX: короткий TTL, до и после истечения
    r.execute_command("SET", "ttlkey", "x", "PX", "150")
    check("TTL before expiry", r.get("ttlkey"), "x")
    time.sleep(0.25)
    check("TTL after expiry", r.get("ttlkey"), None)

    # без TTL — живёт
    r.set("persist", "x")
    time.sleep(0.25)
    check("no TTL persists", r.get("persist"), "x")


def test_type():
    print("\n[redis-py TYPE]")
    r = redis.Redis(host=HOST, port=PORT, decode_responses=True, protocol=2)

    # несуществующий ключ -> none
    check("TYPE missing key", r.type("type_absent"), "none")

    # строка -> string
    r.set("type_str", "v")
    check("TYPE string", r.type("type_str"), "string")

    # пустая строка тоже string
    r.set("type_empty", "")
    check("TYPE empty string", r.type("type_empty"), "string")

    # список -> list
    r.rpush("type_list", "a", "b")
    check("TYPE list", r.type("type_list"), "list")

    # список опустошён LPOP -> ключ удалён -> none
    r.rpush("type_drain", "x")
    r.lpop("type_drain")
    check("TYPE drained list -> none", r.type("type_drain"), "none")

    # истёкший по TTL ключ -> none
    r.execute_command("SET", "type_ttl", "x", "PX", "100")
    check("TYPE before expiry", r.type("type_ttl"), "string")
    time.sleep(0.2)
    check("TYPE after expiry -> none", r.type("type_ttl"), "none")

    # арность: TYPE без ключа -> ошибка
    try:
        r.execute_command("TYPE")
        check_true("TYPE no key -> error", False)
    except redis.ResponseError:
        check_true("TYPE no key -> error", True)

    # арность: лишний аргумент -> ошибка
    try:
        r.execute_command("TYPE", "type_str", "extra")
        check_true("TYPE extra arg -> error", False)
    except redis.ResponseError:
        check_true("TYPE extra arg -> error", True)


def test_xadd():
    print("\n[redis-py XADD]")
    r = redis.Redis(host=HOST, port=PORT, decode_responses=True, protocol=2)

    # явный ID возвращается как есть
    check("XADD explicit id", r.xadd("s1", {"foo": "bar"}, id="0-1"), "0-1")

    # ключ теперь имеет тип stream
    check("XADD -> TYPE stream", r.type("s1"), "stream")

    # реалистичный ID
    check("XADD ms-seq id", r.xadd("s2", {"temperature": "36", "humidity": "95"},
                                   id="1526919030474-0"), "1526919030474-0")
    check("XADD s2 type stream", r.type("s2"), "stream")

    # дозапись в существующий stream (те же имена полей)
    check("XADD append", r.xadd("s1", {"foo": "baz"}, id="0-2"), "0-2")

    # --- валидация ID ---

    # 0-0 запрещён: должен быть строго больше 0-0
    try:
        r.xadd("v_zero", {"a": "b"}, id="0-0")
        check_true("XADD 0-0 -> error", False)
    except redis.ResponseError as e:
        check_true("XADD 0-0 -> must be greater than 0-0",
                   "must be greater than 0-0" in str(e))

    # 0-1 — минимально допустимый на новом ключе
    check("XADD 0-1 minimal ok", r.xadd("v_min", {"a": "b"}, id="0-1"), "0-1")

    # монотонность: равный top -> ошибка
    r.xadd("v_mono", {"a": "b"}, id="5-5")
    try:
        r.xadd("v_mono", {"a": "b"}, id="5-5")
        check_true("XADD equal top -> error", False)
    except redis.ResponseError as e:
        check_true("XADD equal top -> smaller/equal",
                   "equal or smaller" in str(e))

    # меньший seq при том же ms -> ошибка
    try:
        r.xadd("v_mono", {"a": "b"}, id="5-4")
        check_true("XADD smaller seq -> error", False)
    except redis.ResponseError:
        check_true("XADD smaller seq -> error", True)

    # меньший ms -> ошибка
    try:
        r.xadd("v_mono", {"a": "b"}, id="4-9")
        check_true("XADD smaller ms -> error", False)
    except redis.ResponseError:
        check_true("XADD smaller ms -> error", True)

    # больший seq при том же ms -> ok
    check("XADD greater seq ok", r.xadd("v_mono", {"a": "b"}, id="5-6"), "5-6")
    # больший ms -> ok
    check("XADD greater ms ok", r.xadd("v_mono", {"a": "b"}, id="6-0"), "6-0")

    # битый ID (не ms-seq) -> ошибка
    try:
        r.xadd("v_bad", {"a": "b"}, id="notanid")
        check_true("XADD malformed id -> error", False)
    except redis.ResponseError:
        check_true("XADD malformed id -> error", True)

    # --- авто-генерация seq: "ms-*" ---

    # первый entry с данным ms -> seq 0
    check("XADD ms-* first -> seq 0", r.xadd("g_seq", {"a": "b"}, id="5-*"), "5-0")
    # тот же ms -> seq инкремент
    check("XADD ms-* same ms -> +1", r.xadd("g_seq", {"a": "b"}, id="5-*"), "5-1")
    check("XADD ms-* same ms -> +1 again", r.xadd("g_seq", {"a": "b"}, id="5-*"), "5-2")
    # больший ms -> seq сбрасывается в 0
    check("XADD ms-* new ms -> seq 0", r.xadd("g_seq", {"a": "b"}, id="9-*"), "9-0")

    # спецкейс ms=0: минимальный seq = 1 (т.к. 0-0 запрещён)
    check("XADD 0-* -> 0-1", r.xadd("g_zero", {"a": "b"}, id="0-*"), "0-1")

    # ms-* с ms меньше top -> ошибка
    r.xadd("g_small", {"a": "b"}, id="5-5")
    try:
        r.xadd("g_small", {"a": "b"}, id="4-*")
        check_true("XADD ms-* smaller ms -> error", False)
    except redis.ResponseError:
        check_true("XADD ms-* smaller ms -> error", True)

    # --- полная авто-генерация: "*" ---

    id1 = r.xadd("g_full", {"a": "b"})          # redis-py: id="*" по умолчанию
    id2 = r.xadd("g_full", {"a": "b"})

    def as_pair(s):
        ms, seq = s.split("-")
        return (int(ms), int(seq))

    check_true("XADD * returns ms-seq form", "-" in id1 and "-" in id2)
    check_true("XADD * is monotonic", as_pair(id2) > as_pair(id1))
    check("XADD * -> TYPE stream", r.type("g_full"), "stream")

    # --- арность: XADD без пар поле-значение -> ошибка ---
    try:
        r.execute_command("XADD", "g_nofields", "1-1")
        check_true("XADD no fields -> error", False)
    except redis.ResponseError:
        check_true("XADD no fields -> error", True)

    # нечётное число field-аргументов -> ошибка
    try:
        r.execute_command("XADD", "g_odd", "1-1", "onlyname")
        check_true("XADD dangling field -> error", False)
    except redis.ResponseError:
        check_true("XADD dangling field -> error", True)

    # XADD по строковому ключу -> WRONGTYPE
    r.set("xstr", "v")
    try:
        r.xadd("xstr", {"a": "b"}, id="0-1")
        check_true("XADD on string -> WRONGTYPE", False)
    except redis.ResponseError as e:
        check_true("XADD on string -> WRONGTYPE", "WRONGTYPE" in str(e))

    # сырые байты: ответ — bulk string с ID
    c = conn()
    c.sendall(resp_cmd("XADD", "s_raw", "5-5", "k", "v"))
    check("XADD raw bulk reply", recv_exact(c, len(b"$3\r\n5-5\r\n")), b"$3\r\n5-5\r\n")
    c.sendall(resp_cmd("TYPE", "s_raw"))
    check("TYPE raw stream reply", recv_exact(c, len(b"+stream\r\n")), b"+stream\r\n")
    c.close()


def test_xrange():
    print("\n[redis-py XRANGE]")
    r = redis.Redis(host=HOST, port=PORT, decode_responses=True, protocol=2)

    # детерминированный поток: 1-1, 1-2, 2-0, 2-1, 3-0
    r.xadd("xr", {"a": "1"}, id="1-1")
    r.xadd("xr", {"a": "2"}, id="1-2")
    r.xadd("xr", {"temp": "36", "hum": "95"}, id="2-0")
    r.xadd("xr", {"a": "4"}, id="2-1")
    r.xadd("xr", {"a": "5"}, id="3-0")

    all_ids = ["1-1", "1-2", "2-0", "2-1", "3-0"]

    def ids(res):
        return [entry[0] for entry in res]

    # полный диапазон - .. +
    check("XRANGE - +", ids(r.xrange("xr", "-", "+")), all_ids)

    # поля сохраняются (включая multi-field и порядок значений)
    check("XRANGE fields preserved",
          r.xrange("xr", "2-0", "2-0"),
          [("2-0", {"temp": "36", "hum": "95"})])

    # bare ms: start -> seq 0, stop -> seq MAX
    check("XRANGE bare ms 2 3", ids(r.xrange("xr", "2", "3")), ["2-0", "2-1", "3-0"])
    check("XRANGE bare ms same 1 1", ids(r.xrange("xr", "1", "1")), ["1-1", "1-2"])

    # явные ID, инклюзивно с обеих сторон
    check("XRANGE explicit inclusive", ids(r.xrange("xr", "1-2", "2-0")), ["1-2", "2-0"])

    # один элемент start == stop
    check("XRANGE single id", ids(r.xrange("xr", "2-1", "2-1")), ["2-1"])

    # start seq отсекает меньшие в том же ms
    check("XRANGE start seq boundary", ids(r.xrange("xr", "1-2", "+")),
          ["1-2", "2-0", "2-1", "3-0"])

    # диапазон без совпадений -> пусто
    check("XRANGE no match high", r.xrange("xr", "5", "9"), [])

    # несуществующий ключ -> пусто
    check("XRANGE missing key", r.xrange("no_such_stream", "-", "+"), [])

    # start > stop -> пустой массив (дефолтное поведение redis)
    check("XRANGE start>stop -> empty", r.xrange("xr", "3", "1"), [])

    # WRONGTYPE: строка
    r.set("xr_str", "v")
    try:
        r.xrange("xr_str", "-", "+")
        check_true("XRANGE on string -> WRONGTYPE", False)
    except redis.ResponseError as e:
        check_true("XRANGE on string -> WRONGTYPE", "WRONGTYPE" in str(e))

    # WRONGTYPE: список
    r.rpush("xr_list", "x")
    try:
        r.xrange("xr_list", "-", "+")
        check_true("XRANGE on list -> WRONGTYPE", False)
    except redis.ResponseError as e:
        check_true("XRANGE on list -> WRONGTYPE", "WRONGTYPE" in str(e))

    # битый ID -> ошибка
    for bad in ("notanid", "1-x", "x-1"):
        try:
            r.execute_command("XRANGE", "xr", bad, "+")
            check_true(f"XRANGE malformed id {bad!r} -> error", False)
        except redis.ResponseError:
            check_true(f"XRANGE malformed id {bad!r} -> error", True)

    # арность: слишком мало / слишком много аргументов
    try:
        r.execute_command("XRANGE", "xr", "-")
        check_true("XRANGE missing stop -> error", False)
    except redis.ResponseError:
        check_true("XRANGE missing stop -> error", True)

    try:
        r.execute_command("XRANGE", "xr", "-", "+", "extra")
        check_true("XRANGE too many args -> error", False)
    except redis.ResponseError:
        check_true("XRANGE too many args -> error", True)

    # сырые байты: пустой ответ на несуществующий ключ = *0\r\n
    c = conn()
    c.sendall(resp_cmd("XRANGE", "xr_raw_missing", "-", "+"))
    check("XRANGE raw empty reply", recv_exact(c, len(b"*0\r\n")), b"*0\r\n")
    c.close()


import threading

def test_blpop():
    print("\n[redis-py BLPOP]")
    r = redis.Redis(host=HOST, port=PORT, decode_responses=True, protocol=2)

    # 1. BLPOP на НЕпустом списке — возвращает сразу, как LPOP, но с именем ключа
    r.rpush("bl_ready", "first")
    check("BLPOP on ready list", r.blpop("bl_ready", timeout=1), ("bl_ready", "first"))

    # 2. BLPOP с таймаутом на пустом ключе — вернёт None по истечении
    t0 = time.time()
    check("BLPOP timeout returns nil", r.blpop("bl_empty", timeout=1), None)
    elapsed = time.time() - t0
    check_true("BLPOP waited ~1s", 0.9 <= elapsed <= 1.5)

    # 3. блокирующее пробуждение: один клиент ждёт, другой пушит
    #    ждущий должен проснуться МГНОВЕННО, не по таймауту
    result_box = {}
    def waiter():
        rr = redis.Redis(host=HOST, port=PORT, decode_responses=True, protocol=2)
        result_box["res"] = rr.blpop("bl_wake", timeout=5)  # ждём до 5с
        result_box["t"] = time.time()

    th = threading.Thread(target=waiter)
    t_start = time.time()
    th.start()
    time.sleep(0.3)                 # даём waiter'у точно заблокироваться
    r.rpush("bl_wake", "payload")   # будим его из ОСНОВНОГО соединения
    th.join(timeout=3)

    check("BLPOP woken by push", result_box.get("res"), ("bl_wake", "payload"))
    # проснулся быстро после push, а не досидел до 5с таймаута
    wake_delay = result_box.get("t", t_start + 99) - t_start
    check_true("BLPOP woke promptly after push", wake_delay < 2.0)

    # 4. WRONGTYPE: BLPOP на строке — ошибка сразу, без блокировки
    r.set("bl_str", "x")
    try:
        r.blpop("bl_str", timeout=1)
        check_true("BLPOP on string -> WRONGTYPE", False)
    except redis.ResponseError as e:
        check_true("BLPOP on string -> WRONGTYPE", "WRONGTYPE" in str(e))


# ----------------------------------------------------------------------
# тесты через сырой сокет
# ----------------------------------------------------------------------
def test_raw_protocol():
    print("\n[raw socket protocol]")

    # точные байты ответов
    c = conn()
    c.sendall(resp_cmd("PING"))
    check("raw PING bytes", recv_exact(c, len(b"+PONG\r\n")), b"+PONG\r\n")

    c.sendall(resp_cmd("GET", "missing_xyz"))
    check("raw nil bytes", recv_exact(c, len(b"$-1\r\n")), b"$-1\r\n")

    c.sendall(resp_cmd("SET", "e", ""))
    recv_exact(c, len(b"+OK\r\n"))
    c.sendall(resp_cmd("GET", "e"))
    check("raw empty-string bytes", recv_exact(c, len(b"$0\r\n\r\n")), b"$0\r\n\r\n")
    c.close()

    # пайплайнинг: две команды в одном пакете -> два ответа
    c = conn()
    c.sendall(resp_cmd("PING") + resp_cmd("PING"))
    check("pipeline two replies", recv_exact(c, len(b"+PONG\r\n+PONG\r\n")), b"+PONG\r\n+PONG\r\n")
    c.close()

    # фрагментация: фрейм приходит двумя кусками с паузой
    c = conn()
    c.sendall(b"*2\r\n$4\r\nECHO\r\n$5\r\nhel")  # оборвали посреди bulk
    time.sleep(0.3)
    c.sendall(b"lo\r\n")                          # дослали хвост
    check("fragmented frame", recv_exact(c, len(b"$5\r\nhello\r\n")), b"$5\r\nhello\r\n")
    c.close()

    # битый протокол: неизвестный префикс -> ошибка (начинается с '-')
    c = conn()
    c.sendall(b"XYZ\r\n")
    resp = recv_exact(c, 64)
    check_true("unknown prefix -> error reply", resp.startswith(b"-"))
    c.close()

    # len=2, тело "hi", дальше "XX" вместо \r\n
    c = conn()
    c.sendall(b"*1\r\n$2\r\nhiXX")
    resp = recv_exact(c, 64)
    check_true("bad bulk length -> error reply", resp.startswith(b"-"))
    c.close()


def test_shared_store():
    print("\n[raw socket shared store]")
    # два РАЗНЫХ соединения: запись в одном видна в другом
    a = redis.Redis(host=HOST, port=PORT, decode_responses=True,protocol=2)
    b = redis.Redis(host=HOST, port=PORT, decode_responses=True,protocol=2)
    a.set("shared", "yes")
    check("store shared across connections", b.get("shared"), "yes")


# ----------------------------------------------------------------------
def main():
    binary = sys.argv[1] if len(sys.argv) > 1 else os.path.join(
        os.path.dirname(os.path.abspath(__file__)), "..", "target", "debug", "my-little-redis"
    )
    if not os.path.exists(binary):
        print(f"binary not found: {binary}")
        print("build it first:  cargo build")
        sys.exit(2)

    print(f"starting server: {binary}")
    server = start_server(binary)
    try:
        test_functional()
        test_ttl()
        test_type()
        test_xadd()
        test_xrange()
        test_raw_protocol()
        test_shared_store()
        test_blpop()
    finally:
        server.terminate()
        server.wait()

    print(f"\n{passed} passed, {failed} failed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()