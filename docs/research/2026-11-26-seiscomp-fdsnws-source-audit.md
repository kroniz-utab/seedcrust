# SeisComP `apps/fdsnws` Source Audit

Source-level audit of `reference/seiscomp-main/apps/fdsnws/` anchored to `SeisComP/main` branch `v7` commit `44d0fb33e2734605533d7c88eb049ecd31326eb0` (`refs/heads/v7`, `2026-11-19`), informing `crust-fdsnws` design tickets `#37` (`fdsnws-station`), `#38` (`fdsnws-event`), `#39` (HTTP/WADL/errors/auth/UI), and cross-checked against settled decisions in `#35` and `#36`.

## 1. Inspected Source Inventory

- Core app, init, config, docs:
  - `reference/seiscomp-main/apps/fdsnws/fdsnws.py` (`1757` lines)
  - `reference/seiscomp-main/apps/fdsnws/CMakeLists.txt` (`40` lines)
  - `reference/seiscomp-main/apps/fdsnws/initd.py` (`57` lines)
  - `reference/seiscomp-main/apps/fdsnws/config/fdsnws.cfg` (`17` lines)
  - `reference/seiscomp-main/apps/fdsnws/descriptions/fdsnws.xml` (`367` lines)
  - `reference/seiscomp-main/apps/fdsnws/descriptions/fdsnws.rst` (`773` lines)
- Python package `reference/seiscomp-main/apps/fdsnws/fdsnws/`:
  - `__init__.py` (empty), `station.py` (`936`), `event.py` (`1175`), `dataselect.py` (`796`), `availability.py` (`1445`), `request.py` (`613`), `http.py` (`296`), `utils.py` (`201`), `authresource.py` (`85`), `jwt.py` (`213`), `fastsds.py` (`216`), `reqlog.py` (`140`), `reqtrack.py` (`179`), `log.py` (`101`).
- Static templates, WADLs, XMLs, UI assets under `reference/seiscomp-main/apps/fdsnws/share/`:
  - `station.{wadl,html}`, `station-builder.html`
  - `event.{wadl,html}`, `event-builder.html`, `catalogs.xml`, `contributors.xml`
  - `dataselect.{wadl,html}`, `dataselect-builder.html`
  - `availability.{wadl,html}`, `availability-builder-{query,extent}.html`
  - `css/fdsnws.css`, `js/fdsnws-query.js`, `js/event-time-selection.js`, `js/tcal/tcal.js`
- Test suite & fixtures under `reference/seiscomp-main/apps/fdsnws/test/`:
  - `CMakeLists.txt`, `fdsnwstest.py`, `station.py`, `test-static.py`, `test-station.py`, `test-station-conditional.py`, `test-station-precision.py`, `test-event.py`, `test-dataselect.py`, `test-availability.py`
  - `data/fdsnws.htpasswd`, `data/stationFilter.cfg`, `data/post/station-{7,8}.txt`, `data/results/*`

---

## 2. `fdsnws-station` (`station.py`, `request.py`, `share/station*`) — Informing `#37`

### 2.1 Endpoints, WADL Contract, and Config Coupling

- Version string: `VERSION = "1.1.7"` (`station.py:38`), mounted at `/fdsnws/station/1/version` (`fdsnws.py:1262`).
- Routes under `/fdsnws/station/1/` (`fdsnws.py:1244-1275`): index (`station.html`), `query`, `version`, `application.wadl`, and `builder` (`station-builder.html`). There is **no** `queryauth` endpoint on `station` (even though `share/station.wadl:66,75` lists `401` and `403` in `<response status="...">`).
- `WADLFilter` (`fdsnws.py:1265-1270`, `http.py:112-137`) removes `<param name="matchtimeseries" .../>` from `share/station.wadl` when `dataAvailability.enable=false`, **but forgets to remove `includeavailability`** (`station.wadl:35`), even though `station.py:327-329` rejects `includeavailability=true` with `400 Bad Request` when `dataAvailability.enable=false`.

### 2.2 WADL Parameters vs. Runtime Parsing

| Parameter | Alias(es) | WADL Type / Default | Runtime Behavior (`station.py` & `request.py`) |
| :--- | :--- | :--- | :--- |
| `starttime`, `endtime` | `start`, `end` | `xsd:dateTime` / none | GET only (`request.py:34-35,549-554`). Epoch overlap `[start, end]`. |
| `startbefore`, `startafter`, `endbefore`, `endafter` | none | `xsd:dateTime` / none | GET only (`station.py:66-76`, `request.py:36-42,549-554`); disallowed in POST `key=value` lines (`400`). |
| `network`, `station`, `location`, `channel` | `net`, `sta`, `loc`, `cha` | `xsd:string` / none | GET supports comma-lists & repeated keys; POST uses 5/6-token lines (`request.py:44-48,487-506,567-593`). |
| `minlatitude`, `maxlatitude`, `minlongitude`, `maxlongitude` | `minlat`, `maxlat`, `minlon`, `maxlon` | `xsd:float` / none | Lat `[-90, 90]`, Lon `[-180, 180]`; `minLat > maxLat` raises `400`; `minLon > maxLon` triggers antimeridian wrap (`request.py:154-159,324-331`). |
| `latitude`, `longitude`, `minradius`, `maxradius` | `lat`, `lon`, none, none | `xsd:float` / none | Lat `[-90, 90]`, Lon `[-180, 180]`, Rad `[0, 180]`; `minRad > maxRad` raises `400`; cannot combine with box (`request.py:341-366`). |
| `level` | none | `xsd:string` / `station` | Options `network`, `station`, `channel`, `response`. Runtime also accepts undocumented `net`, `sta`, `cha`, `chan`, `res`, `resp` (`station.py:104-115`). |
| `includerestricted` | none | `xsd:boolean` / `false` | **WADL vs runtime mismatch**: `ro.restricted` defaults to `None`; when omitted and `allowRestricted=true` (config default), restricted items ARE returned (`station.py:88,384-386`). |
| `includeavailability` | none | `xsd:boolean` / `false` | Requires `dataAvailability.enable=true` (`400` otherwise, `station.py:327-329`). Only emits `<DataAvailability>` at `level=channel|response` in XML. |
| `matchtimeseries` | none | `xsd:boolean` / `false` | Requires `dataAvailability.enable=true` (`400` otherwise, `station.py:335-337`); stripped from WADL when disabled. |
| `nodata` | none | `xsd:int` / `204` | Valid values `{204, 404}` (`request.py:258-262`). |
| `format` | none | `xsd:string` / `xml` | Options `xml`, `text`, plus non-standard `fdsnxml`, `stationxml` (`staxml`), `sc3ml` (`trunk`) (`station.py:44-55`). |
| `formatted` | none | `xsd:boolean` / `false` | Non-standard XML pretty-print toggle (`station.py:64,130,364`). Only param in `station.wadl:53-57` with `<doc>`. |
| `updateafter` (bug for `updatedafter`) | none | commented out | **Typo bug**: `station.py:60` defines `PUpdateAfter = ["updateafter"]` (missing `d`). `?updatedafter=...` fails as unknown param (`request.py:514`); `?updateafter=...` fails as unsupported (`station.py:331-333`). |

### 2.3 Filtering Semantics & Edge Cases

- **Numeric float syntax (`request.py:27,442-446`)**: `FloatChars = re.compile(r"[^-0-9.]").search` rejects scientific notation (`e`/`E`), leading `+`, and whitespace inside numbers (`400`, `"scientific notation forbidden by spec"`).
- **Channel wildcards & empty location (`request.py:28-29,90-100,281-284,487-506`)**:
  - `fnmatch.fnmatchcase` implements `*` and `?`.
  - In GET, `network` uses `ChannelExtChars` (`r"[^A-Za-z0-9*?+\-_]"`) while `sta`, `loc`, `cha` use `ChannelChars` (`r"[^A-Za-z0-9*?]"`). In POST (`request.py:582-593`), **all four** (including `net`) use `ChannelChars`, creating a subtle GET/POST discrepancy for network codes containing `+`/`-`/`_`.
  - In GET (`allowEmpty=True`), `loc=` (empty string) and `loc=--` both normalize to `"--"`, and `Channel.match(value, globList, testEmpty=True)` matches `value == ""` against `"--"`.
- **Geographic filtering (`request.py:145-238,321-366`, `station.py:160-167`)**:
  - Applied **only** to `Station` (`sta.latitude()`, `sta.longitude()`); stations missing lat/lon are skipped (`station.py:164-165`). Channel/location coordinates are not geo-filtered.
  - Antimeridian wrap: `b.minLon > b.maxLon` switches to `lon >= b.minLon or lon <= b.maxLon` (`request.py:154-159,220-221`).
  - Partial bounding box (e.g., only `minlon=150`) is valid.
  - Circle edge case (`request.py:349-366`): If `lat` and/or `lon` are given **without** `minradius` or `maxradius`, `hasBCircleRadParam` is `False`, so `self.geo` remains `None` and the coordinates are silently ignored. Conversely, providing `minradius`/`maxradius` without `lat`/`lon` defaults `lat=0.0`, `lon=0.0`.
  - Circle distance uses `seiscomp.math.delazi(c.lat, c.lon, lat, lon)[0]` (degrees).
  - Note on `BCircle.calculateBBox()` (`request.py:171-204`, used by `event.py`): if `lat == 0` and `maxRad > 90`, `b.minLat <= -90` hits the `if` branch leaving `b.maxLat = self.lat + self.maxRad` (>90) instead of `None`, harmless for `lat <= 90` checks.
- **Temporal filtering (`request.py:103-142,290-318`, `station.py:133-250`)**:
  - Overlap check (always evaluated if `start` or `end` is set, even alongside window params): `(self.start is None or end is None or end >= self.start) and (self.end is None or start <= self.end)`. Open-ended epochs (`end is None`) always satisfy `starttime`.
  - Window params (evaluated when `not self.simpleTime`): `start < startbefore` (strict), `start > startafter` (strict), `end is not None and end < endbefore` (strict, excludes open epochs), `end is None or end > endafter` (strict, includes open epochs).
  - **Level-specific evaluation (`station.py:393,405,549,557,588,594,640-652,769-783,801-807`)**:
    - `level=network`: `ro.time` is tested against `net.start()/end()`, NOT against station/location/stream epochs (`_matchStation` passes `matchTime=False`).
    - `level=station`: `ro.time` is tested against `sta.start()/end()`, NOT against network, location, or stream epochs (`_matchStation` passes `matchTime=False`).
    - `level=channel|response`: `ro.time` is tested against **both** `loc` (`locationIter(..., True)`) and `stream` (`streamIter(..., True, dac)`), NOT against `net` or `sta`.
    - When `matchtimeseries=true`, `streamIter` (`station.py:240-247`) additionally checks `ro.time.match(extent.start(), extent.end())` even inside `_matchStation` (`level=network|station`).
- **`includerestricted`, `includeavailability`, `matchtimeseries`, and `DataAvailabilityCache` trap**:
  - `skipRestricted = not self._allowRestricted or (ro.restricted is not None and not ro.restricted)` (`station.py:384-386`). When `includerestricted` is omitted, `station-builder.html:137-138` even labels the checkbox `"Exclude Restricted Channels"` (`value="false"`).
  - `DataAvailabilityCache` (`fdsnws.py:289-331,1278-1308`): when `serveAvailability=false`, `app._openStreams` is `None`, so line 305 evaluates `restricted = True` for every extent! If `allowRestricted=false` and `serveAvailability=false`, `DataAvailabilityCache` drops **all** extents, breaking `includeavailability` and `matchtimeseries` on `fdsnws-station`.
  - When `dataAvailability.enable=true` and `dac` has 0 extents, `station.py:343-345` returns `204` (`nodata` applies) with typo `"no data availabiltiy extent information found"`.

### 2.4 `format=text` Formatting & StationXML 1.x Serialization Quirks

- **Headers (`station.py:546,583-584,634-636`)**:
  - `level=network`: `#Network|Description|StartTime|EndTime|TotalStations`
  - `level=station`: `#Network|Station|Latitude|Longitude|Elevation|SiteName|StartTime|EndTime`
  - `level=channel`: `#Network|Station|Location|Channel|Latitude|Longitude|Elevation|Depth|Azimuth|Dip|SensorDescription|Scale|ScaleFreq|ScaleUnits|SampleRate|StartTime|EndTime`
  - **CRITICAL HEADER QUIRK**: Column 13 is **`ScaleFreq`** (`station.py:635`, `test/data/results/station-1.txt:1`), NOT `ScaleFrequency` as written in the FDSN `fdsnws-station` v1.1 spec.
- **Formatting & ordering (`station.py:512-529,571-728`)**:
  - Timestamps (`_formatEpoch`): `%FT%T` when `microseconds() == 0`, else `%FT%T.%f` (trailing fractional zeros stripped by SeisComP, **NO trailing `Z`**). Open `EndTime` is `""`.
  - Empty `Location` is `""` (empty between pipes, e.g., `DK|OVD||HHE|...` in `station-1.txt:7`), NOT `--`.
  - `level=network` `TotalStations` emits `net.stationCount()` (total filtered-inventory stations in network, ignoring query filters).
  - `level=station` `SiteName` reads `sta.description()`.
  - `level=channel` `Latitude`/`Longitude`/`Elevation` come from `SensorLocation` (`loc`), NOT `Station` (`station.py:660-668`). `SampleRate` is `str(num / denom)`.
  - Lines are buffered in memory and sorted lexicographically by key (`{net} {start}`, `{net}.{sta} {start}`, `{net}.{sta}.{loc}.{cha} {start}`) at `station.py:725`.
- **StationXML serialization (`station.py:355,414-498,837-933`, `test/data/results/station-4.txt`, `station-6.txt`)**:
  - `format=xml|fdsnxml` calls `Exporter.Create("fdsnxml")`, emitting `<FDSNStationXML xmlns="http://www.fdsn.org/xml/station/1" schemaVersion="1.2">`, `<Source>SeisComP</Source>`, `<Sender>{agencyID}</Sender>`, `<Created>...Z</Created>`.
  - Empty location code is `locationCode=""`.
  - `<DataAvailability><Extent start="...Z" end="...Z"/></DataAvailability>` is placed as the first child of `<Channel>` (only at `level=channel|response`).
  - When `level=channel`, `station.py:893` clears `newSensor.setResponse("")` to suppress missing-response exporter warnings while keeping `<Sensor>` and `<Datalogger>` metadata without `<Decimation>`.
  - When datalogger gain unit is empty in SC3 inventory, `<OutputUnits><Name/></OutputUnits>` is emitted empty (`station-4.txt`).
  - **`queryObjects` double-counting bug (`station.py:451-452`)**: `staCount += newNet.stationCount(); objCount += staCount + 1;` adds cumulative `staCount` on every network iteration.
  - **Conditional requests (`station.py:460-463,735-764`, `test-station-conditional.py`)**: If `handleConditionalRequests=true`, `Last-Modified` uses inventory load/reload time (`self._timeInventoryLoaded`). When `If-Modified-Since` is present (and `If-None-Match` is absent) and `<=` inventory load time, filtering still executes so empty matches return `204`/`404`, and only matching queries return `304 Not Modified` (stripping `Content-Type` in `http.py:90`).
  - **Coordinate precision (`fdsnws.py:1733-1752`, `test-station-precision.py`)**: `inventoryCoordinatePrecision` rounds `Station` and `SensorLocation` lat/lon on load/reload before queries run.

---

## 3. `fdsnws-event` (`event.py`, `share/event*`) — Informing `#38`

### 3.1 Endpoints, WADL, and Parameters

- Version: `VERSION = "1.3.0"` (`event.py:53`), GET + OPTIONS only (`fdsnws.py:1196-1208`, `event.py:343-408`).
- Routes under `/fdsnws/event/1/`: `event.html`, `query`, `catalogs` (static `share/catalogs.xml` -> `<Catalogs>\n</Catalogs>`), `contributors` (static `share/contributors.xml` -> `<Contributors>\n</Contributors>`), `version`, `application.wadl`, `builder` (`event-builder.html`).
- `WADLFilter` (`fdsnws.py:1224-1233`) strips `includecomments` when `hideComments=true` and `includestationmagnitudes` when `hideStationMagnitudes=true` (default `true` in `fdsnws.py:402`). Bug at `fdsnws.py:1232`: `except Exception` instantiates `NoResource(StationVersion)` instead of `EventVersion`.

| Parameter | Alias(es) | WADL Type / Default | Runtime Behavior (`event.py` & `request.py`) |
| :--- | :--- | :--- | :--- |
| `starttime`, `endtime` | `start`, `end` | `xsd:dateTime` / none | Inclusive bounds on preferred origin time `o.$time_value` + `_ms` (`event.py:1024-1040`). |
| Box / Circle geo | `minlat`, `maxlat`, `minlon`, `maxlon`, `lat`, `lon`, `minradius`, `maxradius` | `xsd:float` / none | Applied to preferred origin `o.$latitude_value`, `o.$longitude_value` (`event.py:1043-1059`). |
| `mindepth`, `maxdepth` | none | `xsd:float` / none | No domain clamp (allows negative/zero, `test-event.py:116`). Requires `o.$depth_used` truthy (`event.py:1062-1069`). |
| `minmagnitude`, `maxmagnitude` | `minmag`, `maxmag` | `xsd:float` / none | No domain clamp (`event.py:220-223,1092-1097`). |
| `magnitudetype` | `magtype` | `xsd:string` / none | Searches preferred origin magnitudes UNION derived origin magnitudes of preferred FM (`event.py:1107-1128`). |
| `eventtype` | none | `xsd:string` / none | Comma-list (`getListValues`), case-insensitive QuakeML types + `"unknown"` (`IS NULL`) + `ExtraEventTypes` expansion (`event.py:115-122,229-249`). |
| `includeallorigins` | `allorigins` | `xsd:boolean` / `false` | Controls loading all `OriginReference`s vs `preferredOriginID` only (`event.py:486-498`). |
| `includeallmagnitudes` | `allmagnitudes`, `allmags` | `xsd:boolean` / `false` | Loads all magnitudes of exported origins vs preferred/moment magnitudes (`event.py:603-612`). |
| `includearrivals` | `allarrivals` | `xsd:boolean` / `false` | Loads arrivals on exported origins (`event.py:641-651`). |
| `eventid` | none | **(no `type`)**, `repeating="true"` | Repeated keys (`getValues`), NOT comma-split. Mutual exclusion with filter params (`event.py:283-303`). |
| `limit` | none | `xsd:int` / none | Range `[1, 2^64-1]` (`DBMaxUInt`, `event.py:51,263`). |
| `offset` | none | `xsd:int` / `1` | 1-based; range `[1, 2^64-1]`, decremented by `1` (`self.offset -= 1`, `event.py:264-269`). |
| `orderby` | none | `xsd:string` / `time` | `time`, `time-asc`, `magnitude`, `magnitude-asc` (`event.py:78,270-275,1131-1135`). |
| `contributor` | none | `xsd:string` / none | Repeated keys (`getValues`), case-insensitive `UPPER(...) IN (...)` mapped via `agencyIDPolicy` (`event.py:988-1013`). |
| `catalog` | none | `xsd:string` / none | Unsupported: returns `400` if present (`event.py:364-366`). |
| `updatedafter` | none | `xsd:dateTime` / none | Strict `>` on `creationtime`/`modificationtime` of 4 objects: Event, pref Origin, pref Magnitude, pref FM (`event.py:1073-1088`). |
| `format` | none | `xsd:string` / `xml` | `xml`, `text`, plus `qml`, `qml-rt`, `sc3ml`, `csv` (`event.py:70-79`). Configurable via `eventFormats`. |
| `nodata` | none | `xsd:int` / `204` | `{204, 404}`. |
| Non-standard XML flags | `picks`, `fm`, `allfms`, `stamts`, `stamags`, `comments`, `formatted` | `xsd:boolean` | `includepicks` default `true` (`event.py:463-464`, `event.wadl:85`), others default `false`. Note `descriptions/fdsnws.rst:252,254` erroneously swaps `includepicks`/`includecomments` defaults. |

### 3.2 Query, SQL, Serialization, and Edge-Case Quirks

1. **`eventid` mutual-exclusion omission (`event.py:283-303`)**: `eventid` may not be combined with `time`, `geo`, `depth`, `mag`, `limit`, `offset`, `orderBy`, `catalogs`, `contributors`, or `updatedAfter`. However, `ro.eventTypes` and `ro.staMags` are omitted from `filterParams` (`event.py:283-294`), and the `eventid` branch (`event.py:811-843`) ignores `ro.eventTypes` while still enforcing server `eventType.whitelist`/`blacklist` and `evaluationMode`.
2. **`orderby=magnitude*` silently drops events without a preferred magnitude (`event.py:875-876,1101-1105`)**: `reqMag = ro.mag or orderByMag` forces an inner join on `@Magnitude m` matching `e.$preferredMagnitudeID` when `magnitudetype` is omitted.
3. **Sub-second sort tie omission & distance subquery ordering (`event.py:879-882,1131-1149`)**:
   - `colOrderBy = "o.$time_value"` omits `o.$time_value_ms`, so events in the same second have arbitrary order.
   - When `lat`/`lon` + `minradius`/`maxradius` is active, `event.py:1138-1148` wraps `SELECT * FROM ({q}) AS subquery WHERE distance ...` around the `ORDER BY`, which places `ORDER BY` inside a derived subquery.
4. **1-based `offset` without `limit` uses `2^64 - 1` (`event.py:1151-1162`)**: Sets `LIMIT 18446744073709551615` (`DBMaxUInt`) to appease MySQL syntax. Binding `u64::MAX` into a signed `i64` parameter in SQLite or PostgreSQL (`sqlx`) would fail or wrap negative unless capped at `i64::MAX` (`9223372036854775807`).
5. **`eventtype` `ExtraEventTypes` mapping (`event.py:115-122,238-247`)**: Querying `induced or triggered event` also matches `INDUCED_EARTHQUAKE`; querying `other event` also matches `DUPLICATE`, `NOT_LOCATABLE`, `OUTSIDE_OF_NETWORK_INTEREST`. Config `eventType.blacklist` overrides `eventType.whitelist` on overlap (`fdsnws.py:691-704`).
6. **`contributor` / `agencyIDPolicy` (`event.py:55-64,422-443,988-1013`)**: Policies `Event` (default), `Origin`, `EventOrigin`, `OriginEvent` govern both SQL filtering and `format=text` `Contributor` column. Unset `creationInfo` resolves to `""`, so `contributor=` matches events without an agencyID.
7. **XML detail flags & bugs (`event.py:454-692`)**:
   - Even with `includeallorigins=false`, `mt.derivedOriginID()` (`event.py:548`) and the parent origin of `preferredMagnitudeID` / `momentMagnitudeID` (`event.py:572-580`) are added to `originIDs` and exported.
   - **Duplicate loop bug (`event.py:554-556`)**: `for _ in range(fm.momentTensorCount()): objCount += self._loadComments(dbq, mt)` calls `loadComments` `N` times per moment tensor when `includecomments=true` and multiple MTs exist.
   - `format=xml` (`qml1.2`) emits QuakeML 1.2 (`xmlns="http://quakeml.org/xmlns/bed/1.2" xmlns:q="http://quakeml.org/xmlns/quakeml/1.2"`) with depths in **meters** and `smi:` prefixes (`test/data/results/event-6.txt`). `format=qml-rt` emits QuakeML-RT 1.2 (`event-7.txt`) with `<originReference>` and `<magnitudeReference>`.
8. **`format=text` exact format (`event.py:705-800`, `test/data/results/event-1.txt`)**:
   - Header: `#EventID|Time|Latitude|Longitude|Depth/km|Author|Catalog|Contributor|ContributorID|MagType|Magnitude|MagAuthor|EventLocationName|EventType`
   - `Time`: `o.time().value().toString("%FT%T.%f")` — **NO trailing `Z`** (unlike QuakeML/CSV outputs).
   - `Depth/km`: `str(o.depth().value())` (km).
   - `Catalog`: always empty `""`. `ContributorID`: always `eID`.
   - `EventLocationName`: first `EventDescription` with `type() == REGION_NAME`.
   - `EventType`: `QMLTypeMapper.EventTypeToString(e.type())`, else `""`.
   - Quirk: Header is written at `event.py:714` before validating `preferredOriginID` for each event (`event.py:723-730`), so `eventid=` targeting an event lacking a preferred origin emits a header-only `200 OK` instead of `204`.

---

## 4. Core HTTP, WADL, POST, Auth, DataSelect, Availability, UI, and Tests — Informing `#39` & Cross-Checking `#35`/`#36`

### 4.1 Error Template Formatting (`http.py:24-92`)

`HTTP.renderErrorPage` (`http.py:26-41`) sets `Content-Type: text/plain; charset=utf-8` (for non-204 responses) and renders a 10-line template containing the 5 FDSN sections separated by blank lines:

```text
Error %i: %s

%s

Usage details are available from %s

Request:
%s

Request Submitted:
%s

Service Version:
%s
```

- Uses `http.RESPONSES[code]` (`Error 400: Bad Request`, etc.).
- `Usage details` is `b"%s/" % request.path.rpartition(b"/")[0]` (relative path only, e.g., `/fdsnws/station/1/`).
- `Request:` is `request.uri` (relative path + query string only, ignoring `Host` or proxy headers).
- `Request Submitted:` is `Time.UTC().toString("%FT%T.%f")` (**NO trailing `Z`**).
- Top-level `NoResource` (`http.py:178-187`) uses `http.py:17` `VERSION = "1.2.5"`.

### 4.2 WADL Generation & ObsPy Pitfalls (`share/*.wadl`, `http.py:112-138`, `fdsnws.py:1118-1119`)

- Sets `.wadl` and `.xml` MIME type to `application/xml; charset=utf-8` (`fdsnws.py:1118-1119`).
- `<resources base="/fdsnws/<service>/1">` is relative (`localhost`-independent, though non-root reverse-proxy prefixes break without rewriting).
- Observed ObsPy / client compliance pitfalls in SeisComP's WADLs:
  1. Most `<param>` elements lack `<doc>` elements (`station.wadl:10-50`, `event.wadl:10-30,40-47,69-82`, `dataselect.wadl:32-48`, `availability.wadl:40-77,100-129`).
  2. Missing `type` attributes on `dataselect.wadl:38` (`quality`) and `event.wadl:29` (`eventid`, which should be `xsd:string`).
  3. `dataselect.wadl` omits `<resource path="auth">` even when `auth.enable=true` (`fdsnws.py:1168-1185`), which breaks ObsPy `client.set_eida_token()`.
  4. `dataselect.wadl` omits `minimumlength` and `longestonly`, whereas `dataselect.py:57,100-104` parses them (allowing `0`/`false`, returning `400` only if truthy/non-zero).
  5. `WADLFilter` (`http.py:112-137`) relies on fragile whitespace-stripped line matching (`<param`, `name="..."`, `</param>`).

### 4.3 URI Length (`414`) and `nodata=204|404` Edge Cases

- **Missing `414` enforcement**: Although all four WADLs declare `414`, SeisComP `fdsnws` never checks URI byte length (`<= 2000` bytes per Commonalities v1.2).
- **`nodata=204|404` header leaks & behavior**:
  - `http.py:46-54` rewrites `code == 204` to `ro.noData` (`204` or `404`), returning `b""` on `204` and error text on `404`.
  - **Bug in `station.py:352,363` and `availability.py:350-354`**: `Content-Type` (and in `availability`, `Content-Disposition: inline; filename=...`) is set **before** `deferToThread`, so `204 No Content` responses erroneously carry `Content-Type: application/xml` / `text/plain` / `application/json` / `text/csv` (and `test-station-conditional.py:113,153` asserts this header on `204`!). `dataselect.py:281-285` avoids this by setting headers only when writing the first data chunk.
  - Note literal spelling `"no matching availabilty information found"` (`station.py:344`, `availability.py:749,1303,1318`).
  - **`dataselect` `403` vs `204` (`dataselect.py:638-765`)**: Unauthenticated requests to `/query` return `403 Forbidden` if all matched items are restricted, `200 OK` (open streams only) if mixed, and `204`/`404` if nothing matched. Bug at `dataselect.py:638,644`: when `trackerList` is empty (`trackdb.enable=false` and `requestLog=""`), `forbidden` is set to `True` at the network/station loop *before* checking if any location/channel/time actually matches, returning `403` for non-existent channels on restricted stations when tracking is off vs `204` when tracking is on!

### 4.4 POST Body Parsing Rules & Limits (`request.py:520-610`)

- Raw `text/plain` line iteration (`req.content`); **no** POST body byte cap and **no** line count cap.
- Empty lines and `#` comment lines are ignored after `.strip()`.
- Any line containing `=` (`line.split("=", 1)`) is parsed as `key=value` regardless of position in the body (even after stream lines); `TimeParams` and `StreamParams` raise `400`, keys in `self.POSTParams` append to `_args` (first wins in `getFirstValue`, except `Channel`/list params), unknown keys raise `400`.
- Stream lines require `5` or `6` whitespace-separated tokens (`NET STA LOC CHA START [END]`; 6th token `END` is optional). Missing `f` in `request.py:570` (`"invalid number of stream components in line {nLine}"`), and invalid date strings in `toks[4]`/`toks[5]` leave `Time.FromString` as `None`, causing `AttributeError` (`500`) on `.iso()` (`request.py:597-601`).
- **Broken `POST` on `availability/1/query` (`availability.py:266`)**: `parsePOST` populates `self.streams` and leaves `self.channel` as `None`, so line 266 `if not self.channel: raise ValueError("Request contains no selections")` rejects **every** `POST` request to `/fdsnws/availability/1/query` with `400`.

### 4.5 Authentication: HTTP Digest, EIDA `/auth`, JWT Bearer, and `Access`

- **HTTP Digest (`fdsnws.py:104-110,1101-1104,1755-1759`)**:
  - Twisted `DigestCredentialFactory("MD5", ...)` backed by `FilePasswordDB` reading plaintext `username:password` from `htpasswd` (`descriptions/fdsnws.xml:100-102`).
  - `HTTPAuthSessionWrapper` intercepts `OPTIONS` to return `Allow: GET,HEAD,POST,OPTIONS` unauthenticated (`fdsnws.py:105-108`).
  - **Mutual exclusion**: setting `auth.enable=true` replaces `FilePasswordDB` with `UsernamePasswordChecker(self._userdb)`, disabling static `htpasswd` users (`fdsnws.py:1101-1104`).
- **EIDA PGP `/auth` (`authresource.py:29-85`, `fdsnws.py:141-194,1179-1185`)**:
  - Mounted only at `POST /fdsnws/dataselect/1/auth` when `auth.enable=true`.
  - Decrypts GPG-signed JSON via `gnupg.GPG`; requires `trust_level >= TRUST_FULLY` (`400` otherwise; `500` on `OSError`), parses `valid_until` via `dateutil.parser.parse`, rejects expired (`<= 0` -> `400`).
  - Derives `userid = base64.urlsafe_b64encode(hashlib.sha256(verified.data).digest()[:18])`, stores random 16-char URL-safe base64 `password` in in-memory `UserDB` (TTL `min(lifetime, 86400s)`, purged every 60s, checked against `auth.blacklist`), returns `200` `text/plain` `userid:password`. Credentials also work on `/fdsnws/availability/1/{queryauth,extentauth}`.
- **JWT Bearer (`jwt.py:1-213`, `fdsnws.py:75-86,428-437,1042-1057,1142-1146,1317-1340`)**:
  - Requires `PyJWT >= 2.0.0`. Mounted on `/dataselect/1/query`, `/availability/1/query`, and `/availability/1/extent` (NOT on `*auth` endpoints!).
  - Accepts both `IAnonymous` (`user=None`) and `IBearerToken` (`Authorization: Bearer <token>` -> `user=payload`). Invalid/expired tokens trigger `401` with `WWW-Authenticate: Bearer error="invalid_token", error_description="..."` (`jwt.py:115-116,138-139`).
  - **Blocking OIDC/JWKS fetch & config bug**: `_CredentialFactory.__update_keys` (`jwt.py:66-80`) runs synchronous `urllib.request.urlopen` on the Twisted reactor thread, caching per-`iss` keys between `updateMinSeconds` (`300`) and `updateMaxSeconds` (`86400`). **`fdsnws.py:828,834` calls `configGetStrings` instead of `configGetInt`**, breaking `time.time() - self.__update_max` (`TypeError`) whenever `jwt.updateMinSeconds` or `jwt.updateMaxSeconds` is explicitly configured in `fdsnws.cfg`!
  - Maps `email` claim -> `payload["mail"]` (`jwt.py:146-147`) and sets `blacklisted=False`.
- **`Access` bindings (`fdsnws.py:197-286,1098-1107`)**:
  - Matches `user["mail"]` (exact or `@domain` suffix, stripping `mail:` prefix) and `user["memberof"]` (`;` split -> `group:<name>`) against SeisComP `Routing.Access` rules at `(net)`, `(net,sta)`, `(net,sta,loc,cha)` with `[accessStart, accessEnd]` containment.
  - Because `self._access = Access()` is created whenever `useAccess`, `auth.enable`, or `jwt.enable` is true (`fdsnws.py:1098-1099`), token-authenticated users are denied **all** restricted data unless `useAccess=true`, whereas static `htpasswd` users with `useAccess=false` (`self._access is None`) gain full restricted access (`dataselect.py:664-675`, `availability.py:159-171`).

### 4.6 `dataselect.py`, `fastsds.py`, `availability.py`, Logging & Tracking

- **`dataselect.py` (`VERSION = "1.1.3"`) & `fastsds.py`**:
  - Supports `sta.archiveNetworkCode()` override (`dataselect.py:124-138,748`), rewriting miniSEED network codes via `mseedlite`.
  - `fastsds://` (`fastsds.py:102-186`) performs interpolation search inside daily SDS files assuming **constant record length** (`reclen = rec.size` from first record) across the entire file.
  - Pre-checks `samplesM` (in millions of samples across matched streams, excluding deprecated `auxStream`s) returning `413` (`dataselect.py:581-584,711-734`); clamps `start >= 1970-01-01T00:00:00.000001Z` (`MinTime`) and `end <= now - realtimeGap` (`dataselect.py:71-87`).
  - Streams via `_WaveformProducer` (`IPushProducer`) in `recordBulkSize` (`102400` B) chunks with `Content-Disposition: attachment; filename={fileNamePrefix}.mseed` (`%time` substituted).
  - `connections` (`5` default) is Twisted's `listenTCP` socket backlog (`fdsnws.py:1452-1454`), not an active concurrency cap.
- **`availability.py` (`VERSION = "1.0.5"`)**:
  - Mounted at `/fdsnws/availability/1/{query,queryauth,extent,extentauth}` (NOT `/fdsnws/ext/availability/1/` despite outdated `descriptions/fdsnws.xml:234` and `Content-Disposition` filename `fdsnws-ext-availability_...` at `availability.py:353`).
  - `quality` accepts `D, M, Q, R, *` (comma-list, uppercase single char or `*`). `merge` accepts `samplerate`, `quality` (and `overlap` on `/query*` only). `orderby` works on `/extent*` only (`400` on `/query*`). `show=latestupdate` and `mergegaps` (`>= 0.0`) apply to `/query*` only. `excludetoolarge` defaults to `true` (if `false`, returns `413` on `segmentOverflow`).
  - **Output formats**:
    - `text`: fixed-width spaces (`#N  S      L   C    Q   SampleRate  Earliest                     Latest`, optional `Updated`, `TimeSpans`, `Restriction`); empty `loc` -> `--`; `Earliest`/`Latest` always `%FT%T.%06dZ`, `Updated` `%FT%TZ`.
    - `geocsv`: `#dataset: GeoCSV 2.0`, `#delimiter: |`, `#field_unit:`, `#field_type:`. **Bugs**: trailing space before `|` in `" |hertz"` / `" |ISO_8601"` (`availability.py:499-504`, visible in `test/data/results/availability-7.txt:3-4`), and empty `loc` stays `""`.
    - `json`: `{"created":"...Z","version": 1.0,"datasources":[...]}` — note **`"version": 1.0` is a JSON number**, not string; `/extent` uses `"timespanCount"`, `/query` omits `"updated"` unless `show=latestupdate`; empty `loc` stays `""`.
    - `request`: no header, `NET STA LOC CHA START END`, empty `loc` -> `--`, and **only this format truncates `start`/`end` to `ro.time`** (`availability.py:459-464`).
  - **Critical `availability.py` bugs**:
    1. `availability.py:163-166`: calls `self.time.start()` / `self.time.end()` as methods (`TypeError` crash when `useAccess=true` + restricted stream + time filter).
    2. `availability.py:1432-1435`: `seg = s` precedes `if seg.sampleRate() != s.sampleRate():`, so `jitter` never updates after the first segment.
    3. `availability.py:1338-1442`: `return` inside `for idList in parentOIDs:` aborts `_lineIter` after the first 1000-extent batch.
- **Logging (`log.py`, `reqlog.py`, `reqtrack.py`)**:
  - `accessLog` (`utils.py:143-198`, `log.py`): async thread writing pipe-delimited rows with daily `.1`..`.7` rotation, `X-Forwarded-For` IP extraction, and blocking `socket.gethostbyaddr`.
  - `requestLog` (`reqlog.py`): JSON lines rotated UTC midnight + `bzip2`, MD5-salted 32-bit `userID`, optional GeoIP, hardcoded `@gfz*.de` / `139.17.` institution tag.
  - `trackdb` (`reqtrack.py`): sends `ArclinkLog` over `LOGGING` messaging channel (`8`-char NSLC truncation, `averageTimeWindow` `-1` overflow sentinel at `2^31`).

### 4.7 Query Builder Web UI (`share/`)

- Served at `/fdsnws/<svc>/1/` (landing HTML) and `/fdsnws/<svc>/1/builder` (or `builder-query` / `builder-extent` on `availability`), loading `../../css/fdsnws.css`, `../../js/fdsnws-query.js`, `../../js/tcal/tcal.{js,css}`, and (`dataselect-builder.html` only) `../../js/event-time-selection.js`.
- `fdsnws-query.js`: dynamically builds GET URLs, hides unselected geo box/circle tables via `offsetParent === null`, swaps `query` -> `queryauth`/`extentauth` on checkbox check.
- `event-time-selection.js`: probes `../../event/1/version` on load and fetches `../../event/1/query?eventid=...&format=text&nodata=404`, splitting row 2 on `|` col 1 (`Time`) to auto-fill `starttime`/`endtime` +/- minutes.
- UI quirks: `nodata=404` is checked by default in all 5 builders; `station-builder.html:137-138` labels `includerestricted` `"Exclude Restricted Channels"` (`value="false"`) and disables `updateafter`; `availability-builder-query.html:95` disables `orderby` and omits any way to pass `excludetoolarge=false`.

### 4.8 `test/` Coverage & Black-Box Replay Assets

| Test File | Scope & Assertions | Reusable Fixtures / Replay Value |
| :--- | :--- | :--- |
| `test-static.py` | Index HTMLs, `version`, `application.wadl`, `catalogs`, `contributors`, `builder*` across all 4 services | Route/content-type smoke matrix (`fdsnwstest.py` `ignoreRanges` byte-diff pattern). |
| `test-station.py` + `station.py` | 6 GET (text channel, `includerestricted=false`, `startbefore`, `includeavailability=true`, `sc3ml` radial+response, UTF-8 `DK.OVD`) + 2 POST (`post/station-{7,8}.txt`) | `test/data/post/station-{7,8}.txt`, `results/station-{1..8}.txt`, `stationFilter.cfg` (`AM` shared/restricted + `DK.OVD` UTF-8). |
| `test-station-conditional.py` | 28 cases (`If-Modified-Since` across `200`/`204`/`304`, `text`/`xml`/`sc3ml`, 4 `level`s, `Last-Modified`) | Verifies `204` takes precedence over `304` on empty query matches. |
| `test-station-precision.py` | 1 case (`inventoryCoordinatePrecision=2`) | `results/station-precision-1.txt`. |
| `test-event.py` | 19 cases (`updatedafter` microsecond edge, `text`/`xml`/`qml-rt`/`sc3ml`/`csv`, `eventtype=earthquake,unknown`, `eventid` + detail flags, `magnitudetype=Mw` derived origin, antimeridian wrap, radial edge, `includestationmagnitudes`, `maxdepth=0` -> `204`) | `results/event-{1..13,updatedafter-1..3,stamags-1..3}.txt` (source events in `test/data/seiscomp.sqlite3`). |
| `test-dataselect.py` | 4 HTTP (`403` unauth `R0F05`, open `EHZ`, windowed `R187C`, Digest `sysop:sysop` `queryauth` 1000x10-thread concurrency) + `fdsnws://` RecordStream | `test/data/sds/`, `fdsnws.htpasswd` (`sysop:sysop`), `results/dataselect-{2,3,4,6}.mseed`. |
| `test-availability.py` | 21 cases (9 `/extent*`, 12 `/query*`; `merge`, `mergegaps=10.0`, `orderby`, `limit`, `includerestricted`, `show=latestupdate`, `text`/`geocsv`/`json`/`request`, Digest auth) | `results/availability-{1..21}.txt` (note SeisComP-specific GeoCSV/untruncated quirks). |

---

## 5. Cross-Check Against Settled Decisions (`#35`, `#36`) and Baseline Docs

1. **CRITICAL TRAP (`#36`): `dataselect` `quality=B` semantics (`dataselect.py:54,66,566`, `dataselect.wadl:38`)**:
   - In FDSN `fdsnws-dataselect` and SeisComP WADL, `quality=B` is the **default** meaning *"Best available"* (any SEED quality indicator `D`, `R`, `Q`, `M`). Real miniSEED headers never contain `'B'`.
   - When implementing native `quality` index pruning in `#36`, `crust-fdsnws` **MUST** treat `quality=B` (or omitted `quality`) as unrestricted (`IN ('D','R','Q','M')` or no filter), NOT as `quality = 'B'`, otherwise all default `dataselect` queries will return `204`!
2. **`fdsnws-station` `format=text` `ScaleFreq` vs `ScaleFrequency` & trailing `Z` (`#37`)**:
   - Baseline doc (`docs/research/2026-11-26-fdsn-webservices-spec-and-architecture.md:112`) cites `ScaleFrequency` per `fdsnws-station` v1.1 prose, whereas SeisComP (`station.py:635`, `station-1.txt:1`) emits `ScaleFreq`, omits `Z` on `format=text` timestamps (same in `event.py:713`), and uses `""` instead of `--` for empty location codes in `station` text/XML. `#37` should decide explicitly whether to follow FDSN v1.1 `ScaleFrequency` or match SeisComP `ScaleFreq` (and verify ObsPy/Pyrocko `format=text` parsers, which generally split by `|` and skip line 1 header `#...`, though downstream scripts inspecting column names by string can care).
3. **`fdsnws-station` `includerestricted` default inversion (`#37`)**:
   - SeisComP's `station.wadl:34` advertises `default="false"` while `station.py:384-386` defaults omitted queries to including restricted metadata. `#37` should keep spec-compliant `default="false"` (with optional operator config override accurately reflected in WADL).
4. **`fdsnws-availability` JSON `"version"`, GeoCSV header, and truncation (`#36`)**:
   - Baseline doc (`2026-11-26-fdsn-webservices-spec-and-architecture.md:116-117`) mentions `#format: geocsv.1.0` and JSON `version: "1.0"` (string). SeisComP (`availability.py:518,561`) emits `#dataset: GeoCSV 2.0` (matching GeoCSV 2.0 / EarthScope) and JSON `"version": 1.0` (number, matching `fdsnws-availability-1.0.schema.json`!). `#36` should emit JSON `"version": 1.0` as a number and follow GeoCSV 2.0 without SeisComP's space-before-pipe typo (`" |hertz"`).
   - SeisComP truncates `earliest`/`latest` to requested `[starttime, endtime]` **only** for `format=request` (`availability.py:459-464`), whereas `fdsnws-availability` v1.0 truncates spans on `/query` across all formats. `#36` should verify against `fdsnws-availability` v1.0 spec (truncate on `/query` for all formats, or document clearly if `extent` stays untruncated).
   - SeisComP serves `/fdsnws/availability/1/*` (not `/fdsnws/ext/availability/1/*`). `#36`'s decision to serve `/fdsnws/availability/1/*` plus `/fdsnws/ext/availability/1/*` alias safely supports both FDSN standard clients and legacy SeisComP-doc users.
   - Do **not** port SeisComP's `POST /availability/1/query` bug (`availability.py:266`), `useAccess` time-method crash (`availability.py:163`), `jitter` non-update (`availability.py:1434`), or 1000-extent truncation bug (`availability.py:1442`).
5. **`fdsnws-event` SQL `offset` without `limit` & `ORDER BY` inside subquery (`#38`)**:
   - SeisComP uses `DBMaxUInt = 2^64-1` (`event.py:51,1155`) for `LIMIT` when only `offset` is passed. In `crust-fdsnws` (`sqlx` over SQLite/Postgres/MySQL), `i64::MAX` (`9223372036854775807`) is safe for SQLite and PostgreSQL (and `u64::MAX` only if MySQL requires it, or omit `LIMIT` on Postgres/SQLite `-1`), avoiding SQLite/Postgres `i64` overflow.
   - Do **not** repeat SeisComP's sub-second `ORDER BY o.$time_value` tie omission (`event.py:882`), nor place `ORDER BY` solely inside a radial-distance subquery (`event.py:1131-1149`) where outer filtering can scramble row order.
   - Remember `eventid` mutual-exclusion must also reject `eventtype` / `includestationmagnitudes` if disallowed by FDSN v1.2 spec (SeisComP accidentally allowed them past validation in `event.py:283-294`).
6. **Auth, `414`, `204` headers, WADL, and Proxy URLs (`#35`, `#36`, `#39`)**:
   - `#35` `crates/crust-auth` (`HA1` Digest hashes) replaces SeisComP's plaintext `htpasswd`, and `#35`/`#36` allows Digest + JWT Bearer + stateless EIDA `/auth` to coexist simultaneously (whereas SeisComP disables `htpasswd` when `auth.enable=true`, mounts JWT only on `/query`/`/extent`, and omits `<resource path="auth">` from `dataselect.wadl`).
   - `#39` must enforce the Commonalities `2000`-byte URI limit (`414`, missing in SeisComP), avoid leaking `Content-Type`/`Content-Disposition` onto `204 No Content` responses (SeisComP leaks them on `station` and `availability`), ensure every WADL `<param>` has `<doc>` and accurate `type`/`default` for ObsPy `WADLParser`, and use `#35`'s `public_base_url` > trusted proxy headers > `Host` precedence for WADL/error/builder URLs.
   - Note POST lines in SeisComP (`request.py:569`) permit optional 6th token (`END`), while `#36` specifies 6-token `NET STA LOC CHA START END`; `#36`/`#39` should check whether `station` POST or legacy clients send 5-token lines (or explicitly require 6 tokens per spec).
   - Note `dataselect` `sta.archiveNetworkCode()` (`dataselect.py:748`) and `fastsds` fixed-`reclen` assumption (`fastsds.py:107`) do not carry over to `crust-fdsnws` (which uses `availability.db` + `crust-mseed` supporting variable record lengths and miniSEED v2/v3).

---

## 6. Note on `SeisComP/main` `v7` vs `main` Delta (`apps/fdsnws/`)

Comparing `main` (`64a4b34`) against `v7` (`44d0fb3`) across `apps/fdsnws/` shows 6 touched files (`12` insertions, `21` deletions) with zero divergence in FDSN protocol, WADL, query, or serialization behavior:

- `Time.GMT()` vs `Time.UTC()`: `v7` calls `seiscomp.core.Time.GMT()` instead of `Time.UTC()` across `fdsnws.py`, `availability.py`, `http.py`, `reqtrack.py`, `request.py`, and `utils.py` (an internal SeisComP C++ API rename only).
- `DataAvailabilityCache` loading (`fdsnws.py:899-903`, `321`): `v7` uses `self.query().loadDataExtents(da)` and `app.query().getCachedId(e)` instead of manual `getObjects(..., DataExtent.TypeInfo())` iteration; this shortens `fdsnws.py` by 9 lines after line 899 (so post-line-900 `fdsnws.py` citations from `main` shift by `-9` on `v7`, e.g., `DigestCredentialFactory` sits at `fdsnws.py:1748-1749` on `v7`, `listenTCP` at `fdsnws.py:1443`, `FilePasswordDB` at `fdsnws.py:1095`, `WADLFilter` `station.wadl` at `fdsnws.py:1258`, and `event.wadl` at `fdsnws.py:1221`).
