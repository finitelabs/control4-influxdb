<!-- Copyright 2026 Finite Labs, LLC. Licensed under the GNU AGPL-3.0. -->

<img alt="InfluxDB Data Logger" src="./images/header.png" width="500"/>

______________________________________________________________________

# <span style="color:#020A47">Overview</span>

> DISCLAIMER: This software is neither affiliated with nor endorsed by either
> Control4 or InfluxData.

The InfluxDB Data Logger driver allows you to log Control4 variable changes to
an InfluxDB time-series database. Configure measurements, bind Control4
variables as fields or tags, and let the driver handle batched writes with
automatic offline buffering and retry.

# <span style="color:#020A47">Index</span>

<div style="font-size: small">

- [System Requirements](#system-requirements)
- [Features](#features)
- [Installer Setup](#installer-setup)
  - [Driver Installation](#driver-installation)
  - [Driver Setup](#driver-setup)
    - [Driver Tabs](#driver-tabs)
      - [Settings](#settings)
    - [Driver Properties](#driver-properties)
      - [Cloud Settings](#cloud-settings)
      - [Driver Settings](#driver-settings)
      - [InfluxDB Settings](#influxdb-settings)
      - [Offline Buffer and Retry](#offline-buffer-and-retry)
    - [Driver Actions](#driver-actions)
- [Programming](#programming)
  - [Events](#events)
  - [Variables](#variables)
  - [Conditionals](#conditionals)
- [Support](#support)
- [Changelog](#changelog)

</div>

# <span style="color:#020A47">System Requirements</span>

- Control4 OS 3.3.0 or later
- InfluxDB 3.x instance accessible from the Control4 controller over the network
- A valid InfluxDB API token with write permissions

# <span style="color:#020A47">Features</span>

- Log any Control4 variable to InfluxDB as a field or tag
- Define multiple measurements with independent write intervals
- Configurable timestamp precision (nanoseconds, microseconds, milliseconds,
  seconds)
- Automatic offline buffering within a fixed memory limit
- Exponential-backoff retry when the InfluxDB server is unreachable
- Extended outage notification event
- Connection status events and conditionals for programming

# <span style="color:#020A47">Installer Setup</span>

## Driver Installation

1. Download the latest `control4-influxdb.zip` from
   [Github](https://github.com/finitelabs/control4-influxdb/releases/latest).
1. Extract and
   [install](https://www.control4.com/help/c4/software/cpro/dealer-composer-help/content/composerpro_userguide/adding_drivers_manually.htm)
   all `.c4z` files.
1. Use the "Search" tab to find the "Influxdb" driver and add it to your
   project.
1. Configure the [InfluxDB Settings](#influxdb-settings) with the connection
   information for your InfluxDB instance. The
   [`Driver Status`](#driver-status-read-only) will display `Connected`
   automatically once the URL, API Token, and Database are set.
1. Create measurements on the Settings tab's [Measurements](#measurements) view
   and map Control4 variables to them.

## Driver Setup

### Driver Tabs

Additional tabs shown while in the
[System Design mode](https://www.control4.com/help/c4/software/cpro/dealer-composer-help/content/composerpro_userguide/system_design_view.htm),
next to the "Properties", "Actions", "Documentation", and "Lua" tabs.

#### Settings

The Settings tab contains three views:

##### Status

Shows what the driver is doing, what it logs, and its properties.

<img alt="Status" src="./images/ui-status.png" width="640"/>

1. **Status** - the driver's status, as Composer's Driver Status shows it, with
   the InfluxDB URL, the database, and the time of the last write.
1. **Measurements / Readings / Points written / Buffered / Dropped / Write
   errors / Watchdog fires** - how many measurements and readings are set up on
   the Measurements view, then the points written, waiting to be sent and
   dropped, the write errors and the watchdog fires since the driver started.
1. **Properties** - the driver's properties, grouped as in Composer. A change is
   saved as soon as you make it, and a value the driver can't take is marked at
   its field. Passwords are set in Composer. See
   [Driver Properties](#driver-properties) for each one.

##### Measurements

Configure measurements, schemas, and per-device readings.

<img alt="Measurements" src="./images/ui-measurements.png" width="640"/>

1. **+ Add Measurement** - create a new measurement (the name becomes the
   InfluxDB table name)
1. **Measurement name** - click to open the editor. The table shows configured
   fields, tags, reading count, and status at a glance.
1. **Delete** - remove the measurement and all its readings

##### Measurement Editor

Click a measurement name in the list to open the editor. The editor lets you
define the schema, configure write settings, and map device variables to each
column.

<img alt="Measurement Editor" src="./images/ui-measurement-editor.png" width="640"/>

1. **Back to Measurements** - return to the list view
1. **Schema** - define the InfluxDB columns. Add **fields** (numeric data like
   `level`, `temperature`) and **tags** (string labels like `device_name`,
   `room_name`). Use the input boxes and **Add** buttons to create them. Each
   field row carries a **type** selector - `Auto`, `Float`, `Integer`, `String`
   or `Boolean`. `Auto` infers the type from each value, which types a column
   twice if its readings mix whole and fractional numbers, and InfluxDB rejects
   the write. Pinning a type keeps every reading agreeing. The type belongs to
   the column, so it is set here rather than per reading. Tags are always
   strings and have no type selector.
1. **Settings** - **Write Interval** controls how often data is sent (use
   `Default` to inherit the global interval). **Dedup** skips writes when values
   haven't changed. **Enabled** toggles data collection.
1. **Readings** - each reading represents one device's data mapped to this
   measurement's schema. Add one reading per device you want to log.
1. **Add Reading** - enter a label and click to add a new reading
1. **Reading card** - shows the reading label, **+ Device Tags** shortcut
   (auto-populates `device_name` and `room_name` from the device ID),
   **Enabled** toggle, and **Remove** button
1. **Mapping row** - one row per schema column. Each row has:
   - **Name** - the field or tag from the schema (blue = field, green = tag)
   - **Source** - `Variable` (from a device) or `Literal` (a fixed value)
   - **Device** - searchable picker for the Control4 device (Variable only)
   - **Variable** - the device variable to read (Variable only)
   - **Transform** - optional Lua expression (see [Transforms](#transforms))
   - **Preview** - live result evaluated on the controller, shown the way it
     will be written. A field previews under its schema type, so `0`, `0.0`,
     `"0"` and `false` are told apart, and a type the value cannot be coerced
     into shows an error here before the reading is saved.

##### Transforms

Transforms are standard Lua expressions. The raw value is available as `value`.

| Function             | Description                           | Example                             |
| -------------------- | ------------------------------------- | ----------------------------------- |
| `device_name(value)` | Resolve device ID to its display name | `850` → `Entry Door Lock`           |
| `room_name(value)`   | Resolve device ID to its room name    | `850` → `1-Car Garage`              |
| `map({key = val})`   | Map string values to numbers          | `map({normal = 100, warning = 30})` |
| `c2f(value)`         | Celsius to Fahrenheit                 | `20` → `68`                         |
| `f2c(value)`         | Fahrenheit to Celsius                 | `68` → `20`                         |

You can also use any Lua math expression:

- `value * 100` - scale a value
- `math.floor(value)` - round down
- `tonumber(value) or 0` - ensure numeric

> **Note:** Transform expressions use standard Lua syntax. Table constructors
> use `=` not `:` (e.g., `map({normal = 100})` not `map({"normal": 100})`).

### Driver Properties

#### Cloud Settings

##### Automatic Updates \[ Off | **_On_** \]

Enables or disables automatic driver updates from GitHub releases.

##### Update Channel \[ **_Production_** | Prerelease \]

Sets the update channel for which releases are considered during automatic
updates from GitHub releases.

#### Driver Settings

##### Driver Status (read-only)

Displays the current status of the driver.

##### Driver Version (read-only)

Displays the current version of the driver.

##### Log Level \[ 0 - Fatal | 1 - Error | 2 - Warning | **_3 - Info_** | 4 - Debug | 5 - Trace | 6 - Ultra \]

Sets the logging level. Default is `3 - Info`.

##### Log Mode \[ **_Off_** | Print | Log | Print and Log \]

Sets the logging mode. Default is `Off`.

#### InfluxDB Settings

##### InfluxDB URL

Full URL of the InfluxDB instance (e.g., `http://influxdb.local:8086`).

##### API Token

InfluxDB API authentication token. This field is masked in Composer Pro.

##### Database

InfluxDB database (bucket) name to write into.

##### Write Precision \[ ns | us | **_ms_** | s \]

Timestamp precision for line protocol writes. Default is `ms`.

##### Default Write Interval \[ 10s | 30s | **_1m_** | 5m | 15m \]

How often the driver flushes buffered data points to InfluxDB. Individual
measurements can override this value. Default is `1m`.

#### Offline Buffer and Retry

While InfluxDB can't be reached, the driver keeps unsent points in memory and
sends them when it can. It tries again 5 seconds after a write fails and waits
longer each time, up to 15 minutes, so points can reach InfluxDB up to 15
minutes after it's back. As soon as one write, or the connection test after a
settings change, gets through, every measurement sends what it holds, unless
InfluxDB asked the driver to wait. It holds up to 10,000 points per measurement
and write interval and at most 8 MB across all of them, and then drops the
oldest points from the largest first. Those 8 MB hold about 18 hours for 100
readings that all change every minute, and longer for readings that change less
often.

##### Outage Notification Threshold \[ 1m | **_5m_** | 15m | 30m | 1h \]

Fires the **Extended Outage** event once writes to InfluxDB have failed for this
long, once per outage. Default is `5m`.

### Driver Actions

#### Update Drivers

Trigger the driver to update from the latest release on GitHub, regardless of
the current version.

# <span style="color:#020A47">Programming</span>

## Events

| Event           | Description                                                                                |
| --------------- | ------------------------------------------------------------------------------------------ |
| Connected       | Fires when the driver successfully connects to the InfluxDB server                         |
| Disconnected    | Fires when the driver can't reach the InfluxDB server or a write fails with a server error |
| Write Error     | Fires when a batch write returns a non-2xx response from InfluxDB                          |
| Buffer Full     | Fires when the driver starts dropping unsent points, and again only after delivery resumes |
| Extended Outage | Fires once writes have failed for the **Outage Notification Threshold**, once per outage   |

## Variables

The driver counts what it writes in these variables, from when it last started.
It also subscribes to variables from other drivers to log their values to
InfluxDB.

| Variable               | Type   | Description                                                        |
| ---------------------- | ------ | ------------------------------------------------------------------ |
| INFLUX_POINTS_BUFFERED | INT    | Points waiting to be sent                                          |
| INFLUX_POINTS_WRITTEN  | INT    | Points written to InfluxDB                                         |
| INFLUX_POINTS_DROPPED  | INT    | Points dropped by the memory limit or refused by InfluxDB          |
| INFLUX_WRITE_ERRORS    | INT    | Writes that failed                                                 |
| INFLUX_WATCHDOG_FIRES  | INT    | Writes left with no answer that the driver cleared and sent again  |
| INFLUX_LAST_WRITE_TS   | STRING | Time of the last successful write, in seconds since 1 January 1970 |

## Conditionals

| Conditional        | Type | Description                                                        |
| ------------------ | ---- | ------------------------------------------------------------------ |
| INFLUXDB_CONNECTED | BOOL | `True` when the driver is connected to InfluxDB, `False` otherwise |

# <span style="color:#020A47">Support</span>

If you have any questions or issues integrating this driver with Control4, you
can file an issue on GitHub:

https://github.com/finitelabs/control4-influxdb/issues/new

<a href="https://www.buymeacoffee.com/derek.miller" target="_blank"><img src="https://cdn.buymeacoffee.com/buttons/v2/default-yellow.png" alt="Buy Me A Coffee" style="height: 60px !important;width: 217px !important;" ></a>

# <span style="color:#020A47">Changelog</span>

<!--
Template for a new release entry (copy below the heading, fill in, uncomment):

## v[Version] - YYYY-MM-DD

### Added
- Added

### Fixed
- Fixed

### Changed
- Changed

### Removed
- Removed
-->

## Unreleased

### Fixed

- Fixed the Settings tab clearing a typed setting when the driver turned it
  down. The typed value now stays, with the reason under it, so it can be
  corrected.
- Fixed the Settings tab showing old values after a setting changed elsewhere
  while one of its fields was selected.
- Fixed readings that kept writing an old value after the driver they read from
  updated, until this driver was restarted. They now follow the new values.
- Fixed the Prerelease Update Channel installing an older release when a newer
  beta was out.
- Fixed Update Drivers going back to an older release after Update Channel was
  set to Production.
- Fixed a failed driver update leaving the driver file empty or cut short. The
  old driver file now stays in place.

## v20261127 - 2026-11-27

### Changed

- Changed the Settings tab to show the driver's properties under its status, in
  place of a separate Settings view, with each change saved at once.
- Changed the Status view to show Driver Status as Composer does, with the time
  of the last write and how many measurements and readings are set up.

### Fixed

- Fixed readings that could stop being written after InfluxDB rate limited the
  driver.

## v20261107 - 2026-11-07

### Fixed

- Fixed the driver holding far too much unsent data during an InfluxDB outage,
  so it now keeps at most 8 MB and drops the oldest points first.
- Fixed a failing write being sent again every 5 seconds while InfluxDB was
  down, so retries now wait longer each time, up to 15 minutes.
- Fixed Driver Status reading Connected, and the Disconnected event not firing,
  while the server could not be reached.
- Fixed the Extended Outage event never firing, so it now fires once per outage
  after the Outage Notification Threshold.
- Fixed the Buffer Full event firing for every point lost, so it now fires once
  each time points start being lost.
- Fixed writes for a measurement stopping until the driver was reloaded when a
  request to InfluxDB never got an answer.
- Fixed a logged variable whose value is not a finite number being written as a
  wrong number, or making InfluxDB refuse the rest of the write.
- Fixed every point being written at the wrong time when Write Precision was set
  to anything but ms.
- Fixed saving text in the Settings tab that held accented letters, other
  alphabets or a less-than sign.
- Fixed changing Automatic Updates or Update Channel on one InfluxDB driver
  briefly holding up the others.

### Removed

- Removed the Max Buffer Size and Offline Buffer Size properties and the Clear
  Offline Buffer action, which never did anything, since the driver now limits
  unsent data itself.

## v20260816 - 2026-08-16

### Added

- Added pinning a schema field's InfluxDB type instead of inferring it from each
  value, so a measurement whose readings mix whole and fractional numbers is no
  longer rejected, and the mapping preview shows the pinned type.
- Added logging of variables on agents, including Composer global variables.

### Fixed

- Fixed a measurement's readings on the same schedule being sent in one request
  each instead of in one write.
- Fixed points carrying the time the write arrived rather than the time they
  were read, which drifted by minutes whenever a write was retried.
- Fixed a measurement starting a write while one was still outstanding, which
  let a slow or unreachable InfluxDB build up retries it could not clear.
- Fixed reloading or removing the driver while InfluxDB is unreachable erroring
  during shutdown instead of stopping cleanly.
- Fixed a variable that never changes after startup being skipped indefinitely
  instead of logged.
- Fixed disabling a measurement leaving its buffered points retrying instead of
  stopping its writes.
- Fixed a value of zero appearing blank in the mapping preview.
- Fixed a device appearing in the device picker once for each proxy of the same
  name instead of once.
- Fixed dropdowns and the Delete button in the measurement editor being cut off
  or pushed out of reach.

### Changed

- Changed the web UI to fill the available width and adapt to narrow panes.

## v20260331 - 2026-03-31

### Added

- Added a web UI for configuring measurement schemas, per-device readings, and
  transforms.

## v20260325 - 2026-03-25

### Added

- Added the InfluxDB Data Logger driver.
