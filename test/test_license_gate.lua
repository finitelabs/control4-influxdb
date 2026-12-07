-- The DriverCentral license gate in the real driver: a licensed logger writes, a lapsed one stops, a write held
-- through the stop, and a build with no product stopped from its load.
--
-- Run from the driver root:
--   make test
-- or:
--   ./test/run_test.sh test_license_gate.lua

local T = require("testlib")

require("c4_shim")

-- The DriverCentral build's license gate, driven by the real vendored cloud client against a fake Cloud driver
-- (test/dc_cloud.lua). A licensed logger writes; once the license has read 0 for 30 reads (five minutes) it collects,
-- writes and tests nothing, says so in Driver Status, and a license starts it again at once.
do
  local cloud = require("dc_cloud")
  local common = dofile((debug.getinfo(1, "S").source:match("@(.*[/\\])") or "./") .. "license_gate_common.lua")

  local posts = common.boot({ AC = 1, AS = "License Activated" }, 999)
  local SENSOR, watts = common.SENSOR, 100

  --- `n` rounds of 10 s: one ping, then every timer (the gate's read and the write intervals).
  local function tick(n)
    for _ = 1, n or 1 do
      cloud.poll(1)
      ShimFireTimers()
    end
  end

  --- Whether a variable change and one round reach InfluxDB.
  local function writes()
    local mark = #posts
    watts = watts + 1
    OnWatchedVariableChanged(SENSOR, 1000, tostring(watts))
    tick()
    return common.wrote(posts, mark)
  end

  T.section("A licensed logger writes, and keeps writing")
  do
    T.eq("a variable change is written", writes(), true)
    tick(40)
    T.eq("still written 400 s later", writes(), true)
  end

  T.section("A lapsed license stops it after 30 reads, and nothing goes out while stopped")
  do
    cloud.answer = { AC = 0, AS = "Invalid License" }
    tick(28)
    T.eq("29 reads of 0: still writing", writes(), true)
    tick()
    T.eq("the 30th read stops it", Properties["Driver Status"], "No active license")
    local mark = #posts
    T.eq("a variable change is not written", writes(), false)
    tick(5)
    Properties["InfluxDB URL"] = "http://198.51.100.20:8181"
    OnPropertyChanged("InfluxDB URL")
    T.eq("nothing at all goes out: no write, retry or connection test", #posts, mark)
    T.eq("Driver Status still says why", Properties["Driver Status"], "No active license")
  end

  T.section("A license starts it again at once")
  do
    local mark = #posts
    cloud.answer = { AC = 1, AS = "License Activated" }
    cloud.say({ AC = 1, AS = "License Activated" })
    T.eq("the connection is tested without waiting for a read", #posts > mark, true)
    T.eq("Driver Status no longer says no license", Properties["Driver Status"] ~= "No active license", true)
    T.eq("and a variable change is written again", writes(), true)
  end
end

-- What was already under way when the license gate stops the logger: a write InfluxDB keeps refusing goes out no more,
-- its points wait and go out once a license is back, and a connection test answering after the stop leaves Driver
-- Status saying why.
do
  -- A fresh load, as its own file had: the part above left its driver's timers, the gate and the cloud client loaded.
  KillAllTimers()
  T.unload("^lib%.", "^constants$", "^cloud%-client%-byte$")
  local cloud = require("dc_cloud")
  local common = dofile((debug.getinfo(1, "S").source:match("@(.*[/\\])") or "./") .. "license_gate_common.lua")

  local posts = common.boot({ AC = 1, AS = "License Activated" }, 999)
  local SENSOR, watts = common.SENSOR, 100

  --- `n` rounds of 10 s: one ping, then every timer (the gate's read, the write intervals and their retries).
  local function tick(n)
    for _ = 1, n or 1 do
      cloud.poll(1)
      ShimFireTimers()
    end
  end

  --- InfluxDB answering every request with `code`, or holding each answer until `release` when `code` is nil. Writes
  --- go out through C4:urlPost and connection tests through lib.http's urlDo, to the same URL, so a write is recorded
  --- as WRITE to tell it from a test.
  local held = {}
  local function answer(code)
    function C4:urlPost(url, _, _, _, callback)
      posts[#posts + 1] = "WRITE " .. tostring(url)
      if callback then
        callback(1, "", code or 204, {}, nil)
      end
      return 1
    end
    urlDo = function(method, url, _, _, callback)
      posts[#posts + 1] = tostring(method) .. " " .. tostring(url)
      if not callback then
        return
      end
      if code then
        callback(nil, code, {}, "", nil, url)
      else
        held[#held + 1] = function()
          callback(nil, 204, {}, "", nil, url)
        end
      end
    end
  end
  local function release()
    local due = held
    held = {}
    for _, fn in ipairs(due) do
      fn()
    end
  end

  --- Whether a write of points, not a connection test, went out after `mark`.
  local function wrote(mark)
    for i = mark + 1, #posts do
      if posts[i]:find("^WRITE ") then
        return true
      end
    end
    return false
  end

  T.section(
    "A write InfluxDB keeps refusing goes out no more once the logger stops, and goes out when a license is back"
  )
  do
    answer(503)
    watts = watts + 1
    OnWatchedVariableChanged(SENSOR, 1000, tostring(watts))
    local mark = #posts
    tick()
    T.eq("licensed, the refused write goes out and is retried", wrote(mark), true)
    cloud.answer = { AC = 0, AS = "Invalid License" }
    tick(30)
    T.eq("the 30th read stops it", Properties["Driver Status"], "No active license")
    mark = #posts
    tick(20)
    T.eq("stopped, the refused write is not retried", wrote(mark), false)
    answer(204)
    mark = #posts
    cloud.answer = { AC = 1, AS = "License Activated" }
    cloud.say({ AC = 1, AS = "License Activated" })
    T.eq("a license sends the points that waited, without waiting for a round", wrote(mark), true)
  end

  T.section("A connection test answering after the stop leaves Driver Status saying why")
  do
    answer(nil)
    Properties["InfluxDB URL"] = "http://198.51.100.21:8181"
    OnPropertyChanged("InfluxDB URL")
    T.eq("the test is under way", #held > 0, true)
    cloud.answer = { AC = 0, AS = "Invalid License" }
    tick(30)
    T.eq("the 30th read stops it", Properties["Driver Status"], "No active license")
    release()
    T.eq("the late answer changes nothing", Properties["Driver Status"], "No active license")
  end
end

-- A DriverCentral build made before its product exists (dc_pid 0) stops itself at its load: the cloud client stays
-- out, and the logger collects, writes and tests nothing, whatever it is configured with.
do
  -- A fresh load, as its own file had: the part above left its driver's timers, the gate and the cloud client loaded.
  KillAllTimers()
  T.unload("^lib%.", "^constants$", "^cloud%-client%-byte$")
  local common = dofile((debug.getinfo(1, "S").source:match("@(.*[/\\])") or "./") .. "license_gate_common.lua")

  local posts = common.boot({ AC = 1, AS = "License Activated" }, 0)

  T.section("With no product, the logger is stopped from its load")
  do
    T.eq("the cloud client is not loaded", package.loaded["cloud-client-byte"], nil)
    T.eq("Driver Status", Properties["Driver Status"], "No active license")
    OnWatchedVariableChanged(common.SENSOR, 1000, "101")
    for _ = 1, 40 do
      ShimFireTimers()
    end
    Properties["InfluxDB URL"] = "http://198.51.100.20:8181"
    OnPropertyChanged("InfluxDB URL")
    T.eq("nothing goes out: no connection test, write or retry", posts, {})
  end
end

T.finish()
