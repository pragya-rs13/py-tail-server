# Tail Server for log file
Sample demo server using HTML, JS, Python, FastAPI 
which works like `tail -f` command for app.log file and broadcasts the newly written log to all connected clients
- assumes app.log is in append only state
- handles edge cases of file being rotated or moved
- websockets for streaming
- watchdog for monitoring and handling OS file events for log file

### Requirements:
- Python 3.11
- [uv for python](https://docs.astral.sh/uv/)

### Server Setup:
1. create venv
```bash
uv venv tailer
```

2. activate venv
```bash
source tailer/bin/activate
```

3. install dependencies
```bash
uv pip install -r requirements.txt
```

4. run server
```bash
python main.py
```

#### Server will be running at `http://localhost:8000`

### Mock log writer:
1. run test_writer to write lines to app.log incrementally in a different terminal tab or instance for testing the tail server
```bash
python test_writer.py
```

2. press keyboard interrupt (ctrl+C) to stop the log writer






