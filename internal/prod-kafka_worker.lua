local args = table.pack(...)

local BRIDGE_HOST        = args[1] or "kafka-bridge"
local BRIDGE_PORT        = tonumber(args[2] or "8080") or 8080
local BRIDGE_HOST_HDR    = args[3] or BRIDGE_HOST
local REQUEST_TOPIC      = args[4] or "dmz.http.requests"
local RESPONSE_TOPIC     = args[5] or "dmz.http.responses"
local DLQ_TOPIC          = args[6] or "dmz.http.dlq"
local LOCAL_ROUTER_HOST  = args[7] or "127.0.0.1"
local LOCAL_ROUTER_PORT  = tonumber(args[8] or "9000") or 9000
local WORKER_GROUP       = args[9] or "internal-http-gateway"
local WORKER_NAME        = args[10] or "internal-worker-1"
local MAX_BODY           = tonumber(args[11] or "1048576") or 1048576
local PROCESSED_TTL_SEC  = tonumber(args[12] or "3600") or 3600

local worker_ready = false
local last_ok_ts = 0
local processed = {}
local consumer_base_path = nil

local function now_sec()
    return os.time()
end

local function mark_ok()
    worker_ready = true
    last_ok_ts = now_sec()
end

local function json_escape(s)
    s = tostring(s or "")
    s = s:gsub('\\', '\\\\')
    s = s:gsub('"', '\\"')
    s = s:gsub('\r', '\\r')
    s = s:gsub('\n', '\\n')
    s = s:gsub('\t', '\\t')
    return s
end

local function json_unescape(s)
    s = tostring(s or "")
    s = s:gsub('\\r', '\r')
    s = s:gsub('\\n', '\n')
    s = s:gsub('\\t', '\t')
    s = s:gsub('\\"', '"')
    s = s:gsub('\\\\', '\\')
    return s
end

local function b64enc(data)
    local b = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/'
    return ((data:gsub('.', function(x)
        local r,bits = '',x:byte()
        for i=8,1,-1 do r = r .. (bits % 2^i - bits % 2^(i-1) > 0 and '1' or '0') end
        return r
    end) .. '0000'):gsub('%d%d%d?%d?%d?%d?', function(x)
        if (#x < 6) then return '' end
        local c = 0
        for i = 1, 6 do c = c + (x:sub(i,i) == '1' and 2^(6-i) or 0) end
        return b:sub(c+1,c+1)
    end) .. ({ '', '==', '=' })[#data % 3 + 1])
end

local function b64dec(data)
    local b = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/'
    data = string.gsub(data or '', '[^'..b..'=]', '')
    return (data:gsub('.', function(x)
        if (x == '=') then return '' end
        local r,f = '', (b:find(x) - 1)
        for i = 6, 1, -1 do r = r .. (f % 2^i - f % 2^(i-1) > 0 and '1' or '0') end
        return r
    end):gsub('%d%d%d?%d?%d?%d?%d?%d?', function(x)
        if (#x ~= 8) then return '' end
        local c = 0
        for i = 1, 8 do c = c + (x:sub(i,i) == '1' and 2^(8-i) or 0) end
        return string.char(c)
    end))
end

local function extract_json_string(src, key)
    local pattern = '"' .. key .. '"%s*:%s*"([^"]*)"'
    local v = src and src:match(pattern) or nil
    if v then return json_unescape(v) end
    return nil
end

local function extract_json_number(src, key)
    local pattern = '"' .. key .. '"%s*:%s*([0-9]+)'
    local v = src and src:match(pattern) or nil
    return v and tonumber(v) or nil
end

local function http_request(host, port, method, path, headers, body)
    local s = core.tcp()
    local ok = s:connect(host .. ':' .. tostring(port))
    if not ok then
        return nil, nil, nil, 'connect failed'
    end

    body = body or ''
    local req = {}
    req[#req+1] = string.format('%s %s HTTP/1.1\r\n', method, path)

    local has_host, has_cl, has_conn = false, false, false
    for k, v in pairs(headers or {}) do
        local lk = k:lower()
        if lk == 'host' then has_host = true end
        if lk == 'content-length' then has_cl = true end
        if lk == 'connection' then has_conn = true end
        req[#req+1] = string.format('%s: %s\r\n', k, v)
    end
    if not has_host then req[#req+1] = string.format('Host: %s\r\n', host) end
    if not has_cl then req[#req+1] = string.format('Content-Length: %d\r\n', #body) end
    if not has_conn then req[#req+1] = 'Connection: close\r\n' end
    req[#req+1] = '\r\n'
    req[#req+1] = body

    s:send(table.concat(req))

    local status_line = s:receive('*l')
    if not status_line then
        return nil, nil, nil, 'no status line'
    end

    local status = tonumber(status_line:match('^HTTP/%d%.%d%s+(%d%d%d)')) or 502
    local reason = status_line:match('^HTTP/%d%.%d%s+%d%d%d%s+(.+)$') or ''

    local resp_headers = {}
    while true do
        local line = s:receive('*l')
        if not line or line == '' then break end
        local k, v = line:match('^([^:]+):%s*(.*)$')
        if k then resp_headers[string.lower(k)] = v end
    end

    local resp_body = ''
    local cl = tonumber(resp_headers['content-length'] or '0')
    if cl > MAX_BODY then
        return 502, 'response too large', { ['content-type'] = 'text/plain; charset=utf-8' }, 'response too large\n'
    end
    if cl > 0 then
        local remaining = cl
        while remaining > 0 do
            local chunk = s:receive(remaining)
            if not chunk then break end
            resp_body = resp_body .. chunk
            remaining = remaining - #chunk
        end
    end

    return status, reason, resp_headers, resp_body
end

local function delete_consumer(base_path)
    if not base_path then return end
    http_request(BRIDGE_HOST, BRIDGE_PORT, 'DELETE', base_path, {
        ['Host'] = BRIDGE_HOST_HDR,
        ['Accept'] = 'application/vnd.kafka.v2+json'
    }, '')
end

local function create_worker_consumer()
    delete_consumer('/consumers/' .. WORKER_GROUP .. '/instances/' .. WORKER_NAME)

    local body = string.format(
        '{"name":"%s","format":"binary","auto.offset.reset":"earliest","enable.auto.commit":false,"consumer.request.timeout.ms":30000}',
        json_escape(WORKER_NAME)
    )

    local status, _, _, resp = http_request(BRIDGE_HOST, BRIDGE_PORT, 'POST', '/consumers/' .. WORKER_GROUP, {
        ['Host'] = BRIDGE_HOST_HDR,
        ['Content-Type'] = 'application/vnd.kafka.v2+json',
        ['Accept'] = 'application/vnd.kafka.v2+json'
    }, body)

    if status ~= 200 then
        core.log(core.err, 'create consumer failed: ' .. tostring(status) .. ' ' .. tostring(resp))
        return nil
    end

    local base_uri = resp and resp:match('"base_uri"%s*:%s*"([^"]+)"') or nil
    local base_path = base_uri and base_uri:match('https?://[^/]+(.*)') or nil
    if not base_path then
        core.log(core.err, 'cannot parse base_uri for worker consumer')
        return nil
    end

    local sub_body = string.format('{"topics":["%s"]}', json_escape(REQUEST_TOPIC))
    local s2 = http_request(BRIDGE_HOST, BRIDGE_PORT, 'POST', base_path .. '/subscription', {
        ['Host'] = BRIDGE_HOST_HDR,
        ['Content-Type'] = 'application/vnd.kafka.v2+json',
        ['Accept'] = 'application/vnd.kafka.v2+json'
    }, sub_body)

    if s2 ~= 204 then
        core.log(core.err, 'subscribe worker consumer failed')
        return nil
    end

    mark_ok()
    return base_path
end

local function commit_offsets(base_path)
    local status, _, _, body = http_request(BRIDGE_HOST, BRIDGE_PORT, 'POST', base_path .. '/offsets', {
        ['Host'] = BRIDGE_HOST_HDR,
        ['Accept'] = 'application/vnd.kafka.v2+json'
    }, '')
    if status == 204 then
        mark_ok()
        return true
    end
    core.log(core.err, 'offset commit failed: ' .. tostring(status) .. ' ' .. tostring(body))
    return false
end

local function parse_header_map(json)
    local out = {}
    local blob = json and json:match('"headers"%s*:%s*%{(.-)%}') or ''
    for k, v in blob:gmatch('"([^"]+)"%s*:%s*"([^"]*)"') do
        out[json_unescape(k):lower()] = json_unescape(v)
    end
    return out
end

local function parse_request_envelope(json)
    return {
        request_id = extract_json_string(json, 'request_id'),
        reply_topic = extract_json_string(json, 'reply_topic') or RESPONSE_TOPIC,
        method = extract_json_string(json, 'method') or 'GET',
        path = extract_json_string(json, 'path') or '/',
        qs = extract_json_string(json, 'qs') or '',
        headers = parse_header_map(json),
        body = b64dec(extract_json_string(json, 'body_b64') or '')
    }
end

local function build_response_envelope(req_id, status, headers, body)
    local keep = {}
    local allowed = {
        ['content-type'] = true,
        ['location'] = true,
        ['cache-control'] = true,
        ['content-disposition'] = true,
        ['retry-after'] = true
    }
    for k, v in pairs(headers or {}) do
        local lk = tostring(k):lower()
        if allowed[lk] then
            keep[#keep+1] = string.format('"%s":"%s"', json_escape(lk), json_escape(v))
        end
    end

    return string.format(
        '{"request_id":"%s","status":%d,"headers":{%s},"body_b64":"%s"}',
        json_escape(req_id),
        status,
        table.concat(keep, ','),
        b64enc(body or '')
    )
end

local function publish_record(topic, key, payload)
    local body = string.format('{"records":[{"key":"%s","value":"%s"}]}', json_escape(key), b64enc(payload))
    local status, _, _, resp = http_request(BRIDGE_HOST, BRIDGE_PORT, 'POST', '/topics/' .. topic, {
        ['Host'] = BRIDGE_HOST_HDR,
        ['Content-Type'] = 'application/vnd.kafka.binary.v2+json',
        ['Accept'] = 'application/vnd.kafka.v2+json'
    }, body)
    if status == 200 then
        mark_ok()
        return true
    end
    core.log(core.err, 'publish to topic ' .. topic .. ' failed: ' .. tostring(status) .. ' ' .. tostring(resp))
    return false
end

local function publish_response(req_id, topic, envelope_json)
    return publish_record(topic or RESPONSE_TOPIC, req_id, envelope_json)
end

local function publish_dlq(req_id, kind, raw, details)
    local payload = string.format(
        '{"kind":"%s","request_id":"%s","details":"%s","raw_b64":"%s"}',
        json_escape(kind), json_escape(req_id or ''), json_escape(details or ''), b64enc(raw or '')
    )
    publish_record(DLQ_TOPIC, req_id or 'unknown', payload)
end

local function proxy_to_local_router(req)
    local pathq = req.path
    if req.qs and req.qs ~= '' then
        pathq = pathq .. '?' .. req.qs
    end

    local headers = {
        ['Host'] = req.headers['host'] or 'internal-gateway.local',
        ['Connection'] = 'close',
        ['X-Request-Id'] = req.headers['x-request-id'] or req.request_id,
        ['X-Correlation-Id'] = req.headers['x-correlation-id'] or req.request_id,
    }

    if req.headers['content-type'] then headers['Content-Type'] = req.headers['content-type'] end
    if req.headers['authorization'] then headers['Authorization'] = req.headers['authorization'] end
    if req.headers['accept'] then headers['Accept'] = req.headers['accept'] end
    if req.headers['idempotency-key'] then headers['Idempotency-Key'] = req.headers['idempotency-key'] end
    if req.headers['user-agent'] then headers['User-Agent'] = req.headers['user-agent'] end

    return http_request(LOCAL_ROUTER_HOST, LOCAL_ROUTER_PORT, req.method, pathq, headers, req.body)
end

local function prune_processed_cache()
    local cutoff = now_sec() - PROCESSED_TTL_SEC
    for k, item in pairs(processed) do
        if item.ts < cutoff then
            processed[k] = nil
        end
    end
end

local function handle_request_record(raw_json)
    local req = parse_request_envelope(raw_json)
    if not req.request_id or req.request_id == '' then
        publish_dlq(nil, 'bad_envelope', raw_json, 'missing request_id')
        return true
    end

    local cached = processed[req.request_id]
    if cached then
        return publish_response(req.request_id, req.reply_topic, cached.response)
    end

    local status, _, headers, body = proxy_to_local_router(req)
    if not status then
        status = 502
        headers = { ['content-type'] = 'text/plain; charset=utf-8' }
        body = 'local router connect failed\n'
    end

    local response = build_response_envelope(req.request_id, status, headers or {}, body or '')
    processed[req.request_id] = { ts = now_sec(), response = response }
    return publish_response(req.request_id, req.reply_topic, response)
end

local function each_value_b64(body)
    local out = {}
    for value_b64 in (body or ''):gmatch('"value"%s*:%s*"([^"]*)"') do
        out[#out+1] = value_b64
    end
    return out
end

local function worker_loop()
    while true do
        prune_processed_cache()

        if not consumer_base_path then
            consumer_base_path = create_worker_consumer()
            if not consumer_base_path then
                worker_ready = false
                core.sleep(2)
            end
        else
            local status, _, _, body = http_request(BRIDGE_HOST, BRIDGE_PORT, 'GET', consumer_base_path .. '/records?timeout=1000', {
                ['Host'] = BRIDGE_HOST_HDR,
                ['Accept'] = 'application/vnd.kafka.binary.v2+json'
            }, '')

            if status == 404 then
                core.log(core.warning, 'worker consumer lost, recreating')
                worker_ready = false
                consumer_base_path = nil
                core.sleep(1)
            elseif status == 200 then
                mark_ok()
                if body and body ~= '[]' then
                    local ok_all = true
                    for _, value_b64 in ipairs(each_value_b64(body)) do
                        local raw = b64dec(value_b64)
                        local ok = handle_request_record(raw)
                        if not ok then ok_all = false end
                    end
                    if ok_all then
                        if not commit_offsets(consumer_base_path) then
                            worker_ready = false
                            consumer_base_path = nil
                        end
                    else
                        worker_ready = false
                        core.log(core.err, 'batch processing failed; offsets not committed')
                        core.sleep(1)
                    end
                else
                    core.msleep(100)
                end
            else
                worker_ready = false
                core.log(core.err, 'poll failed: ' .. tostring(status) .. ' ' .. tostring(body))
                core.sleep(1)
            end
        end
    end
end

core.register_service('worker_readyz', 'http', function(applet)
    local fresh = (now_sec() - last_ok_ts) <= 30
    local code = (worker_ready and fresh and consumer_base_path) and 200 or 503
    local body = code == 200 and 'ready\n' or 'worker not ready\n'
    applet:set_status(code)
    applet:add_header('content-length', tostring(#body))
    applet:add_header('content-type', 'text/plain; charset=utf-8')
    applet:start_response()
    applet:send(body)
end)

core.register_task(worker_loop)
