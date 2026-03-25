local args = table.pack(...)

local BRIDGE_HOST       = args[1] or "kafka-bridge"
local BRIDGE_PORT       = tonumber(args[2] or "8080") or 8080
local BRIDGE_HOST_HDR   = args[3] or BRIDGE_HOST
local REQUEST_TOPIC     = args[4] or "dmz.http.requests"
local RESPONSE_TOPIC    = args[5] or "dmz.http.responses"
local DLQ_TOPIC         = args[6] or "dmz.http.dlq"
local MAX_BODY          = tonumber(args[7] or "1048576") or 1048576
local TOTAL_TIMEOUT_MS  = tonumber(args[8] or "25000") or 25000
local POLL_TIMEOUT_MS   = tonumber(args[9] or "1000") or 1000

math.randomseed(os.time())

local function now_sec()
    return os.time()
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

local function header_get(applet, wanted)
    wanted = wanted:lower()
    for _, h in pairs(applet.headers or {}) do
        local name = (h.name or h[0] or h[1] or ''):lower()
        local value = h.value or h[1] or h[2] or ''
        if name == wanted then
            return value
        end
    end
    return nil
end

local function read_body(applet)
    local len = tonumber(applet.length or 0) or 0
    if len > MAX_BODY then
        return nil, 'request body too large'
    end
    if len == 0 then
        return ''
    end

    local out = {}
    local remaining = len
    while remaining > 0 do
        local chunk = applet:receive(math.min(remaining, 32768))
        if not chunk then break end
        out[#out+1] = chunk
        remaining = remaining - #chunk
    end
    if remaining ~= 0 then
        return nil, 'incomplete request body'
    end
    return table.concat(out)
end

local function sanitize_token(s)
    s = tostring(s or ''):gsub('[^%w%._%-:]', '-')
    if s == '' then s = 'anon' end
    return s:sub(1, 96)
end

local function make_request_id(applet)
    local idem = header_get(applet, 'idempotency-key')
    if idem and idem ~= '' then return sanitize_token(idem) end
    local xid = header_get(applet, 'x-request-id')
    if xid and xid ~= '' then return sanitize_token(xid) end
    return string.format('gw-%d-%d-%06d', core.thread or 0, now_sec(), math.random(0, 999999))
end

local function build_header_json(applet, request_id)
    local passthrough = {
        'host',
        'content-type',
        'authorization',
        'accept',
        'user-agent',
        'idempotency-key',
        'x-request-id',
        'x-correlation-id'
    }

    local parts = {}
    local seen_xrid = false
    for _, name in ipairs(passthrough) do
        local value = header_get(applet, name)
        if value and value ~= '' then
            parts[#parts+1] = string.format('"%s":"%s"', json_escape(name), json_escape(value))
            if name == 'x-request-id' then seen_xrid = true end
        end
    end
    if not seen_xrid then
        parts[#parts+1] = string.format('"x-request-id":"%s"', json_escape(request_id))
    end
    parts[#parts+1] = '"x-forwarded-proto":"https"'
    return '{' .. table.concat(parts, ',') .. '}'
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

    local status = tonumber(status_line:match('^HTTP/%d%.%d%s+(%d%d%d)'))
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

local function parse_base_path(create_body)
    local base_uri = create_body and create_body:match('"base_uri"%s*:%s*"([^"]+)"') or nil
    if not base_uri then return nil end
    return base_uri:match('https?://[^/]+(.*)')
end

local function bridge_openapi_ok()
    local status = http_request(BRIDGE_HOST, BRIDGE_PORT, 'GET', '/openapi', {
        ['Host'] = BRIDGE_HOST_HDR,
        ['Accept'] = 'application/json'
    }, '')
    return status == 200
end

local function create_reply_consumer(request_id)
    local consumer_suffix = sanitize_token(request_id .. '-' .. core.thread .. '-' .. math.random(1000, 9999))
    local group = 'gw-reply-' .. consumer_suffix
    local name = 'c-' .. consumer_suffix
    local body = string.format(
        '{"name":"%s","format":"binary","auto.offset.reset":"latest","enable.auto.commit":false,"consumer.request.timeout.ms":30000}',
        json_escape(name)
    )

    local status, _, _, resp = http_request(BRIDGE_HOST, BRIDGE_PORT, 'POST', '/consumers/' .. group, {
        ['Host'] = BRIDGE_HOST_HDR,
        ['Content-Type'] = 'application/vnd.kafka.v2+json',
        ['Accept'] = 'application/vnd.kafka.v2+json'
    }, body)

    if status ~= 200 then
        return nil, nil, nil, 'create consumer failed: ' .. tostring(status) .. ' ' .. tostring(resp)
    end

    local base_path = parse_base_path(resp)
    if not base_path then
        return nil, nil, nil, 'cannot parse base_uri'
    end

    local sub_body = string.format('{"topics":["%s"]}', json_escape(RESPONSE_TOPIC))
    local s2 = http_request(BRIDGE_HOST, BRIDGE_PORT, 'POST', base_path .. '/subscription', {
        ['Host'] = BRIDGE_HOST_HDR,
        ['Content-Type'] = 'application/vnd.kafka.v2+json',
        ['Accept'] = 'application/vnd.kafka.v2+json'
    }, sub_body)

    if s2 ~= 204 then
        return nil, nil, nil, 'subscribe failed'
    end

    return group, name, base_path
end

local function delete_reply_consumer(base_path)
    if not base_path then return end
    http_request(BRIDGE_HOST, BRIDGE_PORT, 'DELETE', base_path, {
        ['Host'] = BRIDGE_HOST_HDR,
        ['Accept'] = 'application/vnd.kafka.v2+json'
    }, '')
end

local function publish_request(request_id, envelope_json)
    local body = string.format(
        '{"records":[{"key":"%s","value":"%s"}]}',
        json_escape(request_id),
        b64enc(envelope_json)
    )
    local status, _, _, resp = http_request(BRIDGE_HOST, BRIDGE_PORT, 'POST', '/topics/' .. REQUEST_TOPIC, {
        ['Host'] = BRIDGE_HOST_HDR,
        ['Content-Type'] = 'application/vnd.kafka.binary.v2+json',
        ['Accept'] = 'application/vnd.kafka.v2+json'
    }, body)
    return status == 200, status, resp
end

local function publish_dlq(kind, request_id, message)
    local payload = string.format(
        '{"kind":"%s","request_id":"%s","message":"%s"}',
        json_escape(kind), json_escape(request_id or ''), json_escape(message or '')
    )
    local body = string.format('{"records":[{"key":"%s","value":"%s"}]}', json_escape(request_id or 'unknown'), b64enc(payload))
    http_request(BRIDGE_HOST, BRIDGE_PORT, 'POST', '/topics/' .. DLQ_TOPIC, {
        ['Host'] = BRIDGE_HOST_HDR,
        ['Content-Type'] = 'application/vnd.kafka.binary.v2+json',
        ['Accept'] = 'application/vnd.kafka.v2+json'
    }, body)
end

local function extract_records_payloads(body)
    local out = {}
    for value_b64 in (body or ''):gmatch('"value"%s*:%s*"([^"]*)"') do
        out[#out+1] = value_b64
    end
    return out
end

local function parse_header_map(json)
    local out = {}
    local blob = json and json:match('"headers"%s*:%s*%{(.-)%}') or ''
    for k, v in blob:gmatch('"([^"]+)"%s*:%s*"([^"]*)"') do
        out[json_unescape(k):lower()] = json_unescape(v)
    end
    return out
end

local function parse_response_envelope(json)
    return {
        request_id = extract_json_string(json, 'request_id'),
        status = extract_json_number(json, 'status') or 502,
        headers = parse_header_map(json),
        body = b64dec(extract_json_string(json, 'body_b64') or '')
    }
end

local function wait_for_reply(base_path, request_id)
    local deadline = now_sec() + math.floor((TOTAL_TIMEOUT_MS + 999) / 1000)
    while now_sec() <= deadline do
        local status, _, _, body = http_request(BRIDGE_HOST, BRIDGE_PORT, 'GET', base_path .. '/records?timeout=' .. tostring(POLL_TIMEOUT_MS), {
            ['Host'] = BRIDGE_HOST_HDR,
            ['Accept'] = 'application/vnd.kafka.binary.v2+json'
        }, '')

        if status == 404 then
            return nil, 'consumer not found'
        elseif status == 200 and body and body ~= '[]' then
            local records = extract_records_payloads(body)
            for _, value_b64 in ipairs(records) do
                local resp = parse_response_envelope(b64dec(value_b64))
                if resp.request_id == request_id then
                    return resp
                end
            end
        elseif status ~= 200 then
            return nil, 'poll failed: ' .. tostring(status) .. ' ' .. tostring(body)
        end
        core.msleep(50)
    end
    return nil, 'timeout'
end

local function respond(applet, status, headers, body, request_id)
    body = body or ''
    headers = headers or {}
    applet:set_status(status or 500)
    applet:add_header('content-length', tostring(#body))
    applet:add_header('x-request-id', request_id or 'unknown')

    local sent_ct = false
    for k, v in pairs(headers) do
        local lk = tostring(k):lower()
        if lk ~= 'content-length' and lk ~= 'transfer-encoding' and lk ~= 'connection' then
            applet:add_header(k, v)
            if lk == 'content-type' then sent_ct = true end
        end
    end
    if not sent_ct then
        applet:add_header('content-type', 'text/plain; charset=utf-8')
    end
    applet:start_response()
    if #body > 0 then applet:send(body) end
end

core.register_service('gw_readyz', 'http', function(applet)
    if bridge_openapi_ok() then
        respond(applet, 200, { ['content-type'] = 'text/plain; charset=utf-8' }, 'ready\n', 'readyz')
    else
        respond(applet, 503, { ['content-type'] = 'text/plain; charset=utf-8' }, 'bridge unavailable\n', 'readyz')
    end
end)

core.register_service('kafka_http_gateway', 'http', function(applet)
    local request_id = make_request_id(applet)
    local method = applet.method or 'GET'
    local path = applet.path or '/'
    local qs = applet.qs or ''

    local body, err = read_body(applet)
    if not body then
        publish_dlq('bad_request', request_id, err)
        return respond(applet, 413, nil, 'request body rejected\n', request_id)
    end

    local _, _, base_path, cerr = create_reply_consumer(request_id)
    if not base_path then
        publish_dlq('bridge_error', request_id, cerr)
        return respond(applet, 503, nil, 'bridge unavailable\n', request_id)
    end

    local envelope = string.format(
        '{"request_id":"%s","reply_topic":"%s","method":"%s","path":"%s","qs":"%s","headers":%s,"body_b64":"%s"}',
        json_escape(request_id),
        json_escape(RESPONSE_TOPIC),
        json_escape(method),
        json_escape(path),
        json_escape(qs),
        build_header_json(applet, request_id),
        b64enc(body)
    )

    local ok, pstatus, presp = publish_request(request_id, envelope)
    if not ok then
        delete_reply_consumer(base_path)
        publish_dlq('produce_error', request_id, tostring(pstatus) .. ' ' .. tostring(presp))
        return respond(applet, 503, nil, 'failed to enqueue request\n', request_id)
    end

    local reply, rerr = wait_for_reply(base_path, request_id)
    delete_reply_consumer(base_path)

    if not reply then
        publish_dlq('reply_timeout', request_id, rerr)
        return respond(applet, 504, nil, 'upstream timeout\n', request_id)
    end

    return respond(applet, reply.status, reply.headers, reply.body, request_id)
end)
