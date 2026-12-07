-- The driver through an InfluxDB outage: Driver Status and its events, how far apart it retries, what goes out once
-- the server is back, and a 429 whose Retry-After asks for no wait.
--
-- Run from the driver root:
--   make test
-- or:
--   ./test/run_test.sh test_outage.lua

local T = require("testlib")

require("c4_shim")

-- The shim's timers, which every part boots on before it puts the driver on a clock of its own.
local shimSetTimer = C4.SetTimer

-- Driver Status and the Disconnected and Connected events through an outage, in the real driver: a write that can't
-- reach InfluxDB says so, and one that gets through says that.
do
  local cloud = require("dc_cloud")
  local common = dofile((debug.getinfo(1, "S").source:match("@(.*[/\\])") or "./") .. "license_gate_common.lua")

  common.boot({ AC = 1, AS = "License Activated" }, 999)

  local events = {}
  function C4:FireEvent(name)
    events[#events + 1] = name
  end

  local answer = { code = 204 }
  function C4:urlPost(_, _, _, _, callback)
    if callback then
      callback(1, "", answer.code, {}, answer.err)
    end
    return 1
  end

  local watts = 100

  --- A variable change and one round of 10 s.
  local function write()
    watts = watts + 1
    OnWatchedVariableChanged(common.SENSOR, 1000, tostring(watts))
    cloud.poll(1)
    ShimFireTimers()
  end

  local function count(wanted)
    local n = 0
    for _, name in ipairs(events) do
      if name == wanted then
        n = n + 1
      end
    end
    return n
  end

  T.section("The server stops answering")
  do
    write()
    T.eq("Driver Status starts Connected", Properties["Driver Status"], "Connected")
    events = {}
    answer = { code = 0, err = "Connection refused" }
    write()
    T.eq("it reads Disconnected", Properties["Driver Status"], "Disconnected")
    T.eq("Disconnected fires", count("Disconnected"), 1)
    T.eq("the conditional agrees", TC.INFLUXDB_CONNECTED(), false)
    for _ = 1, 5 do
      write()
    end
    T.eq("still Disconnected", Properties["Driver Status"], "Disconnected")
    T.eq("and the event fired only once", count("Disconnected"), 1)
  end

  T.section("The server comes back")
  do
    answer = { code = 204 }
    for _ = 1, 3 do
      write()
    end
    T.eq("it reads Connected", Properties["Driver Status"], "Connected")
    T.eq("Connected fires once", count("Connected"), 1)
    T.eq("the conditional agrees", TC.INFLUXDB_CONNECTED(), true)
  end

  T.section("A rate limit")
  do
    events = {}
    answer = { code = 429 }
    write()
    T.eq("still reads Connected: the server answered", Properties["Driver Status"], "Connected")
    T.eq("no Disconnected", count("Disconnected"), 0)
    T.check("a Write Error says it failed", count("Write Error") >= 1, count("Write Error"))
  end

  -- The delay each outage clock starts with, and what it runs when it comes due.
  local outageDelays, outageClocks = {}, {}
  local driverSetTimer = SetTimer
  SetTimer = function(name, ms, fn, repeating) -- luacheck: ignore
    if name == "InfluxExtendedOutage" then
      outageDelays[#outageDelays + 1] = ms
      outageClocks[#outageClocks + 1] = fn
    end
    return driverSetTimer(name, ms, fn, repeating)
  end

  T.section("A long outage")
  do
    answer = { code = 204 }
    write()
    events = {}
    answer = { code = 0, err = "Connection refused" }
    write()
    T.eq("a failed write starts the clock at the threshold", outageDelays, { 300000 })
    T.eq("Extended Outage waits for it", count("Extended Outage"), 0)
    write()
    T.eq("then fires", count("Extended Outage"), 1)
    for _ = 1, 5 do
      write()
    end
    T.eq("once for the outage", count("Extended Outage"), 1)
    T.eq("and the clock doesn't start again", #outageDelays, 1)

    answer = { code = 204 }
    for _ = 1, 3 do
      write()
    end
    T.eq("the server is back", Properties["Driver Status"], "Connected")
    Properties["Outage Notification Threshold"] = "15m"
    OnPropertyChanged("Outage Notification Threshold")
    answer = { code = 0, err = "Connection refused" }
    write()
    T.eq("the next outage starts the clock at the new threshold", outageDelays[2], 900000)
    write()
    T.eq("and fires again", count("Extended Outage"), 2)
  end

  T.section("A failure that clears before the threshold")
  do
    answer = { code = 204 }
    for _ = 1, 3 do
      write()
    end
    events = {}
    answer = { code = 0, err = "Connection refused" }
    write()
    T.eq("the clock starts", #outageDelays, 3)
    -- The server answers again, and the connection test after a settings change reports connected before the clock
    -- runs out.
    answer = { code = 204 }
    OnPropertyChanged("Database")
    T.eq("the test gets through", Properties["Driver Status"], "Connected")
    ShimFireTimers()
    T.eq("Extended Outage doesn't fire", count("Extended Outage"), 0)
  end

  T.section("A setting that isn't complete isn't an outage")
  do
    local outages = #outageDelays
    answer = { code = 204 }
    for _ = 1, 3 do
      write()
    end
    events = {}
    Properties["InfluxDB URL"] = ""
    OnPropertyChanged("InfluxDB URL")
    T.eq("Driver Status says so", Properties["Driver Status"], "Not configured")
    for _ = 1, 3 do
      write()
    end
    T.eq("no clock starts", #outageDelays, outages)
    T.eq("and Extended Outage doesn't fire", count("Extended Outage"), 0)
  end

  T.section("A connection test that can't reach the server")
  do
    local outages = #outageDelays
    local answeringUrlDo = urlDo
    urlDo = function(_, url, _, _, callback)
      callback("Connection refused", 0, {}, "", nil, url)
    end
    Properties["InfluxDB URL"] = "http://198.51.100.20:8181"
    OnPropertyChanged("InfluxDB URL")
    T.eq("Driver Status shows the test's answer", Properties["Driver Status"], "HTTP 0")
    T.eq("and the clock starts", #outageDelays, outages + 1)
    urlDo = answeringUrlDo
  end

  T.section("A license that lapses during an outage")
  do
    answer = { code = 204 }
    for _ = 1, 3 do
      write()
    end
    events = {}
    local outages = #outageDelays
    cloud.answer = { AC = 0, AS = "Invalid License" }
    for _ = 1, 28 do
      write()
    end
    local answeringUrlDo = urlDo
    urlDo = function(_, url, _, _, callback)
      callback("Connection refused", 0, {}, "", nil, url)
    end
    answer = { code = 0, err = "Connection refused" }
    write()
    T.eq("the clock starts", #outageDelays, outages + 1)
    -- Held back, so it runs out after the driver stops.
    local clock = outageClocks[#outageClocks]
    CancelTimer("InfluxExtendedOutage")
    write()
    T.eq("the 30th read stops the driver", Properties["Driver Status"], "No active license")
    clock()
    T.eq("Extended Outage doesn't fire while it's stopped", count("Extended Outage"), 0)
    cloud.answer = { AC = 1, AS = "License Activated" }
    cloud.say({ AC = 1, AS = "License Activated" })
    T.eq("once licensed, the failing test starts the clock again", #outageDelays, outages + 2)
    write()
    T.eq("and it fires", count("Extended Outage"), 1)
    urlDo = answeringUrlDo
  end
end

-- Retries through an InfluxDB outage, in the real driver on a clock of the test's own: every reading is written
-- again on its interval, and that mustn't retry a server that can't be reached once a tick.
do
  -- The part above left C4:SetTimer on its own clock; this part boots on the shim's, as its own file did.
  C4.SetTimer = shimSetTimer
  T.section("Retries through an outage, on the test's own clock")
  local cloud = require("dc_cloud")
  local common = dofile((debug.getinfo(1, "S").source:match("@(.*[/\\])") or "./") .. "license_gate_common.lua")

  common.boot({ AC = 1, AS = "License Activated" }, 999)

  local now = 0
  local answer = { code = 204 }
  local writes = {}
  function C4:urlPost(url, _, _, _, callback)
    if tostring(url):find("/api/v2/write", 1, true) then
      writes[#writes + 1] = now
    end
    if callback then
      callback(1, "", answer.code, {}, answer.err)
    end
    return 1
  end

  OnWatchedVariableChanged(common.SENSOR, 1000, "100")
  cloud.poll(1)
  ShimFireTimers()
  T.eq("the driver starts Connected", Properties["Driver Status"], "Connected")

  -- From here every timer runs on `now`, which only runUntil moves.
  local timers = {}
  function C4:SetTimer(ms, fn, repeating)
    local t = { at = now + ms / 1000, every = repeating and ms / 1000 or nil, fn = fn }
    t.handle = newproxy(true)
    getmetatable(t.handle).__index = {
      Cancel = function()
        t.cancelled = true
      end,
    }
    timers[#timers + 1] = t
    return t.handle
  end

  --- Runs every timer that comes due up to `stop`, in order.
  local function runUntil(stop)
    while true do
      local nextTimer
      for _, t in ipairs(timers) do
        if not t.cancelled and t.at <= stop and (not nextTimer or t.at < nextTimer.at) then
          nextTimer = t
        end
      end
      if not nextTimer then
        break
      end
      now = nextTimer.at
      if nextTimer.every then
        nextTimer.at = now + nextTimer.every
      else
        nextTimer.cancelled = true
      end
      nextTimer.fn(nextTimer.handle, 0)
    end
    now = stop
  end

  local function since(t0)
    local n = 0
    for _, at in ipairs(writes) do
      if at > t0 then
        n = n + 1
      end
    end
    return n
  end

  -- Moves the reading's interval onto this clock: the timers it had came from the shim's.
  UIRequest(
    "_UPDATE_MEAS_SETTINGS",
    { DATA = C4:Base64Encode(JSON:encode({ measurement = "power", interval = "1m", dedup = false, enabled = true })) }
  )

  T.section("An hour the server can't be reached")
  do
    answer = { code = 0, err = "Connection refused" }
    local start = now
    runUntil(start + 3600)
    print(string.format("  write attempts in the hour: %d, in its last half: %d", since(start), since(start + 1800)))
    T.eq("Driver Status reads Disconnected", Properties["Driver Status"], "Disconnected")
    local first
    for i, at in ipairs(writes) do
      if at > start then
        first = i
        break
      end
    end
    local gaps = {}
    for i = first + 1, first + 6 do
      gaps[#gaps + 1] = writes[i] and writes[i] - writes[i - 1]
    end
    T.eq("each retry waits longer, up to 15 minutes", gaps, { 5, 15, 30, 60, 300, 900 })
    T.truthy("the last half hour tries at most twice", since(start + 1800) <= 2, since(start + 1800))
  end

  T.section("The server comes back")
  do
    answer = { code = 204 }
    local back = now
    runUntil(back + 900)
    T.eq("its points go out by the next retry", Properties["Driver Status"], "Connected")
    T.eq("and nothing is left waiting", tonumber(Variables.INFLUX_POINTS_BUFFERED), 0)
    local delivered = now
    runUntil(delivered + 300)
    T.eq("a reading is written each minute again", since(delivered), 5)
  end
end

-- A 429 whose Retry-After asks for no wait, in the real driver on a clock of the test's own whose timers,
-- like Director's, refuse a delay under 1 ms: the batch must still go out again.
do
  -- The part above left C4:SetTimer on its own clock; this part boots on the shim's, as its own file did.
  C4.SetTimer = shimSetTimer
  T.section("A 429 whose Retry-After asks for no wait")
  local cloud = require("dc_cloud")
  local common = dofile((debug.getinfo(1, "S").source:match("@(.*[/\\])") or "./") .. "license_gate_common.lua")

  common.boot({ AC = 1, AS = "License Activated" }, 999)

  local now = 0
  local queued = {}
  local writes = {}
  function C4:urlPost(url, _, _, _, callback)
    local answer = { code = 204 }
    if tostring(url):find("/api/v2/write", 1, true) then
      answer = table.remove(queued, 1) or answer
      writes[#writes + 1] = { at = now, code = answer.code }
    end
    if callback then
      callback(1, "", answer.code, answer.headers or {}, answer.err)
    end
    return 1
  end

  OnWatchedVariableChanged(common.SENSOR, 1000, "100")
  cloud.poll(1)
  ShimFireTimers()
  T.eq("the driver starts Connected", Properties["Driver Status"], "Connected")

  -- From here every timer runs on `now`, which only runUntil moves.
  local timers = {}
  function C4:SetTimer(ms, fn, repeating)
    if type(ms) ~= "number" then
      error("milliseconds should be a number")
    end
    if ms < 1 then
      error("Invalid argument value")
    end
    local t = { at = now + ms / 1000, every = repeating and ms / 1000 or nil, fn = fn }
    t.handle = newproxy(true)
    getmetatable(t.handle).__index = {
      Cancel = function()
        t.cancelled = true
      end,
    }
    timers[#timers + 1] = t
    return t.handle
  end

  --- Runs every timer that comes due up to `stop`, in order.
  local function runUntil(stop)
    while true do
      local nextTimer
      for _, t in ipairs(timers) do
        if not t.cancelled and t.at <= stop and (not nextTimer or t.at < nextTimer.at) then
          nextTimer = t
        end
      end
      if not nextTimer then
        break
      end
      now = nextTimer.at
      if nextTimer.every then
        nextTimer.at = now + nextTimer.every
      else
        nextTimer.cancelled = true
      end
      nextTimer.fn(nextTimer.handle, 0)
    end
    now = stop
  end

  -- Moves the reading's interval onto this clock: the timers it had came from the shim's.
  UIRequest(
    "_UPDATE_MEAS_SETTINGS",
    { DATA = C4:Base64Encode(JSON:encode({ measurement = "power", interval = "1m", dedup = false, enabled = true })) }
  )

  T.section("A 429 that asks for no wait")
  do
    queued = { { code = 429, headers = { ["Retry-After"] = "0" } } }
    runUntil(now + 120)
    local limited
    for i, w in ipairs(writes) do
      if w.code == 429 then
        limited = i
      end
    end
    T.truthy("the server answered 429", limited)
    local retry = limited and writes[limited + 1]
    T.eq("the batch goes out again a second later", retry and retry.at - writes[limited].at, 1)
    T.eq("and gets through", retry and retry.code, 204)
    T.eq("nothing is left waiting", tonumber(Variables.INFLUX_POINTS_BUFFERED), 0)
    T.eq("Driver Status reads Connected", Properties["Driver Status"], "Connected")
  end
end

-- Recovery after an InfluxDB outage, in the real driver on a clock of the test's own: once anything gets through,
-- every measurement waiting out a retry sends at once, except one the server itself asked to wait.
do
  -- The part above left C4:SetTimer on its own clock; this part boots on the shim's, as its own file did.
  C4.SetTimer = shimSetTimer
  T.section("Recovery after an outage, on the test's own clock")
  local cloud = require("dc_cloud")
  local common = dofile((debug.getinfo(1, "S").source:match("@(.*[/\\])") or "./") .. "license_gate_common.lua")

  common.boot({ AC = 1, AS = "License Activated" }, 999)

  local now = 0
  local DOWN = { code = 0, err = "Connection refused" }
  local UP = { code = 204 }
  --- The server's answer to each measurement's writes, and to a connection test.
  local answers = { power = UP, energy = UP, test = UP }
  local writes = {}
  function C4:urlPost(url, data, _, _, callback)
    local measurement = tostring(data):match("^([^, ]+)")
    local answer = answers[measurement] or UP
    if tostring(url):find("/api/v2/write", 1, true) then
      writes[#writes + 1] = { at = now, measurement = measurement, ok = answer.code == 204 }
    end
    if callback then
      callback(1, "", answer.code, answer.headers or {}, answer.err)
    end
    return 1
  end
  urlDo = function(_, _, _, _, callback)
    if callback then
      callback(answers.test.err, answers.test.code, {}, "", nil)
    end
  end

  local function data(t)
    return { DATA = C4:Base64Encode(JSON:encode(t)) }
  end

  UIRequest("_ADD_MEASUREMENT", data({ name = "energy" }))
  UIRequest("_ADD_FIELD_DEF", data({ measurement = "energy", name = "kwh" }))
  UIRequest("_ADD_READING", data({ measurement = "energy", label = "main" }))
  UIRequest("_SAVE_MAPPING", {
    DATA = data({
      measurement = "energy",
      reading = "main",
      name = "kwh",
      mapping = { source = "variable", varId = common.SENSOR .. ":1001" },
    }).DATA,
  })
  OnWatchedVariableChanged(common.SENSOR, 1000, "100")
  OnWatchedVariableChanged(common.SENSOR, 1001, "7")
  cloud.poll(1)
  ShimFireTimers()
  T.eq("the driver starts Connected", Properties["Driver Status"], "Connected")

  -- From here every timer runs on `now`, which only runUntil moves.
  local timers = {}
  function C4:SetTimer(ms, fn, repeating)
    local t = { at = now + ms / 1000, every = repeating and ms / 1000 or nil, fn = fn }
    t.handle = newproxy(true)
    getmetatable(t.handle).__index = {
      Cancel = function()
        t.cancelled = true
      end,
    }
    timers[#timers + 1] = t
    return t.handle
  end

  --- Runs every timer that comes due up to `stop`, in order.
  local function runUntil(stop)
    while true do
      local nextTimer
      for _, t in ipairs(timers) do
        if not t.cancelled and t.at <= stop and (not nextTimer or t.at < nextTimer.at) then
          nextTimer = t
        end
      end
      if not nextTimer then
        break
      end
      now = nextTimer.at
      if nextTimer.every then
        nextTimer.at = now + nextTimer.every
      else
        nextTimer.cancelled = true
      end
      nextTimer.fn(nextTimer.handle, 0)
    end
    now = stop
  end

  --- When each measurement's first write after `t0` got through.
  local function firstOk(t0)
    local at = {}
    for _, w in ipairs(writes) do
      if w.at > t0 and w.ok and not at[w.measurement] then
        at[w.measurement] = w.at
      end
    end
    return at
  end

  -- Two schedules, so the two measurements fail, and wait out their retries, at different times.
  UIRequest(
    "_UPDATE_MEAS_SETTINGS",
    { DATA = C4:Base64Encode(JSON:encode({ measurement = "power", interval = "1m", dedup = false, enabled = true })) }
  )
  UIRequest(
    "_UPDATE_MEAS_SETTINGS",
    { DATA = C4:Base64Encode(JSON:encode({ measurement = "energy", interval = "5m", dedup = false, enabled = true })) }
  )

  --- An hour in which no write gets through, which leaves both measurements on 15-minute retries.
  local function outage()
    answers = { power = DOWN, energy = DOWN, test = DOWN }
    runUntil(now + 3600)
    T.eq("Driver Status reads Disconnected", Properties["Driver Status"], "Disconnected")
  end

  T.section("The server comes back, and one measurement's retry gets through")
  do
    outage()
    local back = now
    answers = { power = UP, energy = UP, test = UP }
    runUntil(back + 900)
    local at = firstOk(back)
    print(string.format("  first write back: power at +%ds, energy at +%ds", at.power - back, at.energy - back))
    T.eq("the other measurement sends at the same moment", at.energy, at.power)
    T.eq("nothing is left waiting", tonumber(Variables.INFLUX_POINTS_BUFFERED), 0)
  end

  T.section("A connection test gets through first")
  do
    outage()
    answers = { power = UP, energy = UP, test = UP }
    local back = now
    OnPropertyChanged("Database")
    T.eq("Driver Status reads Connected", Properties["Driver Status"], "Connected")
    local at = firstOk(back - 1)
    T.eq("power sends at once", at.power, back)
    T.eq("energy sends at once", at.energy, back)
    T.eq("nothing is left waiting", tonumber(Variables.INFLUX_POINTS_BUFFERED), 0)
  end

  T.section("A measurement the server asked to wait")
  do
    runUntil(now + 600)
    answers = {
      power = DOWN,
      energy = { code = 429, headers = { ["Retry-After"] = "600" } },
      test = DOWN,
    }
    local start = now
    runUntil(start + 300)
    local asked
    for _, w in ipairs(writes) do
      if w.at > start and w.measurement == "energy" and not asked then
        asked = w.at
      end
    end
    T.truthy("energy was asked to wait", asked)
    answers = { power = UP, energy = UP, test = UP }
    local back = now
    runUntil(back + 900)
    local at = firstOk(back)
    print(string.format("  first write back: power at +%ds, energy at +%ds", at.power - back, at.energy - back))
    T.truthy("power gets through first", at.power < at.energy, at.power - back)
    T.truthy("energy keeps the server's 10 minutes", at.energy - asked >= 600, at.energy - asked)
  end

  T.section("A measurement the server keeps refusing while the other gets through")
  do
    answers = { power = UP, energy = { code = 503 }, test = UP }
    local start = now
    runUntil(start + 3600)
    local tries = 0
    for _, w in ipairs(writes) do
      if w.at > start + 1800 and w.measurement == "energy" then
        tries = tries + 1
      end
    end
    print(string.format("  energy's tries in the hour's last half: %d", tries))
    T.truthy("its retries still wait longer each time", tries <= 2, tries)
  end
end

T.finish()
