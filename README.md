# dap-cli

Stateless DAP client for agentic step-debugging. Each invocation opens a
connection, performs one operation, prints JSON to stdout, and closes.

## Install

```bash
pip install -e ".[dev]"
```

## Usage

### 1. Start your DAP adapter

**Python (debugpy):**
```bash
python -m debugpy --listen 5678 --wait-for-client your_script.py
```

**Rust (codelldb):**
```bash
codelldb --port 5680
```

### 2. Attach and wait for first breakpoint

```bash
dap-cli attach --port 5678 --breakpoint src/main.py:42
```

Output:
```json
{
  "stopped": true,
  "reason": "breakpoint",
  "threadId": 1,
  "file": "/abs/path/src/main.py",
  "line": 42,
  "frameId": 3,
  "output": []
}
```

### 3. Inspect state (pass threadId + frameId from previous output)

```bash
dap-cli variables --port 5678 --thread 1 --frame 3
dap-cli evaluate  --port 5678 --thread 1 --frame 3 "x + y"
dap-cli stack     --port 5678 --thread 1
dap-cli threads   --port 5678
```

### 4. Step

```bash
dap-cli step-over --port 5678 --thread 1
dap-cli step-in   --port 5678 --thread 1
dap-cli step-out  --port 5678 --thread 1
dap-cli continue  --port 5678 --thread 1
```

Each step command returns the same JSON shape as `attach`.

## Agent usage pattern

```python
import subprocess, json

def dap(cmd, port, **kwargs):
    args = ["dap-cli", cmd, "--port", str(port)]
    for k, v in kwargs.items():
        args += [f"--{k.replace('_','-')}", str(v)]
    r = subprocess.run(args, capture_output=True, text=True)
    return json.loads(r.stdout)

state = dap("attach", 5678, breakpoint="main.py:10")
state = dap("step-over", 5678, thread=state["threadId"])
vars_ = dap("variables", 5678, thread=state["threadId"], frame=state["frameId"])
```

## Tests

### Offline (stub server, no adapters needed):
```bash
pytest tests/
```

### Record VCR cassettes against live debugpy:
```bash
# Terminal 1:
python -m debugpy --listen 5679 --wait-for-client tests/fixtures/target.py

# Terminal 2:
pytest -m live --vcr-record=all tests/test_python.py
```

### Record VCR cassettes against live codelldb:
```bash
# Terminal 1:
codelldb --port 5680
# (then trigger launch via DAP or use attach mode)

# Terminal 2:
pytest -m live_rust --vcr-record=all tests/test_rust.py
```

Cassettes are stored in `tests/cassettes/`. Commit them to replay without
live adapters.

## Notes on the stateless model

- `attach` always performs the full DAP handshake (initialize → attach →
  configurationDone) and waits for the first `stopped` event.
- `step-*` and `continue` also perform the full handshake, then send the
  step/continue command immediately (the adapter is still paused from the
  previous stop when the process doesn't continue between calls).
- State passed between calls: `--thread` and `--frame` from the previous
  JSON output. No daemon required.
- Output events emitted while the process runs are captured and returned
  in the `"output"` array.
