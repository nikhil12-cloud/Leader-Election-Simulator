# Leader Election Simulator — Backend

This package contains the Python/FastAPI backend only. The React frontend was not present in the uploaded ZIP.

## Backend files
- main.py — FastAPI API and process manager
- node.py — individual simulated node process
- communication.py — TCP message helpers
- heartbeat.py — coordinator heartbeat monitor

## Dependencies
Install with: `pip install -r requirements.txt`

## Local run (from this backend directory)
`uvicorn main:app --host 0.0.0.0 --port 8000`

## Deployment note
The API starts six child Python processes and they communicate over localhost TCP ports 5001–5006. Deploy the API and all child processes together on one persistent service/container. Configure the frontend separately once its source is available. Verify child-process lifecycle and heartbeat behavior on the chosen host before relying on a public demo.
