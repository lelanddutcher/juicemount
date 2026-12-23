package respproxy

// sideIdle is how many of its own Redis connections the proxy keeps open
// between requests (SidePool). It is no limit on how many it uses at once.
//
// Each write in work needs one for a moment. One that does not fit is closed
// after its request and holds a local port for a minute, and a system has about
// 28,000 of these: 470 closed connections a second use them up, and the proxy
// then refuses writes. With 8, 64 parallel deletes closed 569 a second. With 64
// they close none, and 256 parallel deletes of four clients about 100. More
// than 64 made nothing faster. An idle connection costs the proxy 70 KB, and
// Redis takes 10,000 clients.
const sideIdle = 64
