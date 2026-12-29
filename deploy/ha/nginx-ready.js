// Which APIs may get requests, for deploy/ha/nginx.conf (mounted there as /etc/nginx/ready.js).
//
// check() runs every 2 s: GET /v2/ready of each API, through the server on 127.0.0.1 of nginx.conf (its port is
// $ready_port there), which checks their certificates as the requests do. pick() gives each request one of those that answered 200, in turn;
// all three if none did.

const APIS = ['api1', 'api2', 'api3'];

async function check(s) {
    const port = s.variables.ready_port;
    await Promise.all(APIS.map(async (api) => {
        let ready = 0;
        try {
            const reply = await ngx.fetch(`http://127.0.0.1:${port}/ready/${api}`);
            ready = reply.status === 200 ? 1 : 0;
        } catch (e) {
            // no answer: not ready
        }
        ngx.shared.ready.set(api, ready);
    }));
}

function pick(r) {
    const ready = APIS.filter((api) => ngx.shared.ready.get(api) === 1);
    const among = ready.length ? ready : APIS;
    return among[ngx.shared.ready.incr('turn', 1, 0) % among.length];
}

export default { check, pick };
