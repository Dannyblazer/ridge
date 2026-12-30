# Ridge Configuration Reference (v0.1.0)

Ridge reads one YAML file (`ridge.yaml` by default). A **virtual user** runs one **flow** once. A flow is an ordered list of **steps**, and each step is one HTTP request plus the checks on its response.

```bash
go run . -config ridge.yaml
```

Unknown keys are rejected, so a typo or wrong indentation stops the run before any request is sent. Indent with spaces, never tabs. Durations look like `500ms`, `30s` or `2m`.

## Global settings

| Key | Required | Default | Meaning |
|---|---|---|---|
| `base_url` | Yes | none | Prefix for every step path. A trailing slash is removed. |
| `environment` | No | empty | A value starting with `prod` (any case) needs `-confirm-production`. |
| `max_concurrency` | No | 500 | Most requests in flight across all flows. Must be above 0. |
| `max_rps` | Yes | none | Most requests started per second, evenly spaced. |
| `max_wait` | No | 5s | How long after its intended start a request may wait before it is dropped. |
| `timeout` | No | 30s | Longest one request may take once sent. |
| `ramp_up` | No | 0 | Period over which each flow's users arrive. 0 starts them all at once. |
| `seed` | No | 0 | Changes which first name each user gets. Use 0 or more. |
| `auth` | For authenticated flows | none | The shared login flow. |
| `flows` | Yes | none | At least one flow. |

The production guard reads only the `environment` label, not what `base_url` points at.

## Flows

| Key | Required | Default | Meaning |
|---|---|---|---|
| `name` | Yes | none | Shown on the dashboard. Keep unique, and don't use `login`. |
| `app_size` | Yes | none | Number of virtual users, at least 1. |
| `requires_auth` | No | false | Run `auth.steps` for each user first. |
| `start_offset` | No | 0 | Delay before the first user arrives. |
| `steps` | Yes in practice | empty | The requests each user makes. |

Flows run side by side. User *i* (from 0) in a flow arrives at:

```text
start_offset + i × (ramp_up / app_size)
```

Arrivals keep to this schedule even when earlier users are still waiting.

## Steps

| Key | Required | Meaning |
|---|---|---|
| `name` | Yes | Chart and failure label. |
| `method` | Yes | `GET`, `POST` and so on, in capitals. |
| `path` | Yes | Added to `base_url`. Start with `/`. |
| `headers` | No | Header names and values. |
| `payload` | No | Request body, as a string. |
| `expect.status` | Yes | Exact status code that counts as success. |
| `expect.contains` | No | Text the response body must include. |
| `extract` | No | Values to save from a JSON response. |
| `parallel` | No | Fire together with the step before. |
| `slow_threshold_ms` | No | Mark the user as slow above this total latency. |
| `think_time_ms` | No | Pause before sending. |

A failed step stops that user's flow only. Redirects are followed, so `expect.status` checks the final response.

```yaml
- name: create_order
  method: POST
  path: /orders
  headers: { Content-Type: application/json }
  payload: '{"sku":"demo","qty":1}'
  expect: { status: 201, contains: '"id"' }
  extract: { order: data.id }
  slow_threshold_ms: 800
```

## Template variables

Use `{{name}}` style variables in `path`, header values or `payload`. They do not work in `base_url` or `expect.contains`.

| Variable | Example | Notes |
|---|---|---|
| `{{index}}` | `50` | User number from 0, counted across flows in file order. |
| `{{email}}` | `ridge-1798467839-50@example.test` | Includes the run ID. |
| `{{phone}}` | `+99978390000050` | `+999`, last 4 digits of the run ID, 7-digit index. |
| `{{name}}` | `Ada` | One of six first names, so it repeats. |

- With two flows of 50, the first gets 0 to 49 and the second 50 to 99.
- `user{{index}}` repeats on every run, which fails if names must be unique.
- A missing or misspelled variable becomes an **empty string** with no error.
- Values go into the payload without JSON escaping.
- Quote YAML strings containing `{{`, such as `path: "/orders/{{order}}/pay"`.

The run ID is the Unix time unless you set `-run-id`.

## Extracting values

`extract` maps a variable name to a dot-separated path of keys.

| Response | Path |
|---|---|
| `{"token":"abc"}` | `token` |
| `{"user":{"id":"u1"}}` | `user.id` |
| `{"data":{"token":"abc"}}` | `data.token` |

- The value must be a JSON **string**.
- Array positions such as `items.0.id` are not supported.
- The response must be JSON, read up to 1 MB.
- Extraction happens only after the status and text checks pass.

Saved values belong to one user and are available to that user's later steps.

## Parallel steps and think time

A step with `parallel: true` fires with the step before it. The next step without it waits for the whole group.

```yaml
steps:
  - { name: profile, method: GET, path: /me, expect: { status: 200 } }
  - { name: feed, method: GET, path: /posts, expect: { status: 200 }, parallel: true }
  - { name: logout, method: POST, path: /auth/logout, expect: { status: 200 } }
```

A step cannot use a value extracted in its own group. `think_time_ms` counts from when the previous group finished (or from the user's arrival), and is not part of latency.

## Authentication

`auth.steps` run for every user of every flow with `requires_auth: true`. `auth.headers` are added to that flow's steps, not to the auth steps. A step header of the same name wins.

```yaml
auth:
  headers: { Authorization: "Bearer {{token}}" }
  steps:
    - name: register
      method: POST
      path: /auth/register
      headers: &json { Content-Type: application/json }
      payload: '{"email":"{{email}}","name":"user{{index}}","password":"Passw0rd!"}'
      expect: { status: 201 }
      extract: { userID: user.id }
    - name: email-verification
      method: POST
      path: /auth/confirm-email-test
      headers: *json
      payload: '{"user_id":"{{userID}}"}'
      expect: { status: 202 }
    - name: login
      method: POST
      path: /auth/login
      headers: *json
      payload: '{"email":"{{email}}","password":"Passw0rd!"}'
      expect: { status: 200 }
      extract: { token: data.token }
```

Match `data.token` to your real login response. `&json` saves a block and `*json` reuses it.

- Cookies are kept per user.
- Auth steps appear in `login` charts, but their failures count against the flow that needed them.
- There is no token refresh.
- A test-only confirmation route must never exist in production.

## Planning the load

```text
requests per second ≈ total requests / ramp_up in seconds
requests in flight  ≈ requests per second × average latency in seconds
```

For example, 500 users making 1 request each plus 500 making 4 is 2,500 requests. Over 30s that is about 83 per second. At 2.5s latency about 208 are in flight, above a `max_concurrency` of 200, so requests queue inside Ridge.

## Command-line flags

| Flag | Default | Purpose |
|---|---|---|
| `-config` | `ridge.yaml` | Config file. |
| `-run-id` | Unix time | Used in generated emails and phones. |
| `-addr` | `127.0.0.1:8089` | Dashboard address. |
| `-confirm-production` | off | Needed for `prod` environments. |

## Common errors

| Message | Fix |
|---|---|
| `field app_size not found in type main.Step` | A flow is indented as a step. |
| `base_url, max_rps, max_concurrency and flows are required` | Set the missing or zero value. |
| `needs name, method, path and expect.status` | Complete the step. |
| `requires auth but no login steps exist` | Add `auth.steps` or remove `requires_auth`. |
| `extracted in the same parallel group` | Remove `parallel: true` from the dependent step. |
| `extract: no string at ...` | Fix the path, or the value is not a string. |
| `status 404` | Check `base_url` plus `path`. |
| `status 401` | Check the token path and `auth.headers`. |
| `body assertion failed` | The response lacks `expect.contains`. |
| `dropped: exceeded max_wait` | Lower the load or raise the caps. |
| `connection refused` | The API is not running at `base_url`. |

## Not in v0.1.0

`auth.refresh`, `spike`, `data_csv` and `cleanup` are rejected. There is no flow weight, database storage or distributed mode.