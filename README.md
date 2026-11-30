# vless-render

VLESS over WebSocket server (TCP only, no UDP), zero dependencies, plain
Node.js. Built to run on Render's free tier in Oregon (US exit).

## Deploy on Render

1. Create a free Web Service from this repo, region **Oregon**, instance **Free**.
2. Build command: `npm install` (no dependencies, finishes instantly).
   Start command: `node server.js` (or `npm start`).
3. Add an environment variable named `UUID` with a random UUID v4 value.
   This is the node's credential: anyone with it can use the node.
4. Deploy. The service gets a `https://<name>.onrender.com` URL.

## Client link (Shadowrocket / V2Ray clients)

```
vless://<UUID>@<host>:443?encryption=none&security=tls&sni=<host>&type=ws&host=<host>&path=%2F#<name>
```

## Notes

- Free instances spin down after 15 minutes without traffic; the first
  connection afterwards takes ~30-60 seconds to wake the service.
- Plain HTTP requests return `200 ok` on `/` and `404 Not Found` elsewhere.
- The UUID is not stored in this repo; set it as an environment variable.
