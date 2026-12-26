// Plain asserts, real sockets on loopback. Timers longer than a second run 20 times faster
var assert = require('assert');
var net = require('net');
var realSetTimeout = global.setTimeout;
var realNow = Date.now;
var started = realNow();
Date.now = function() { return started + (realNow() - started) * 20; };
global.setTimeout = function(fn, ms) { return realSetTimeout(fn, ms > 1000 ? ms / 20 : ms); };
var Swarm = require('../');

var IH = new Array(41).join('a');
var ID = '-TS0008-abcdefabcdef';
var HANDSHAKE = Buffer.concat([new Buffer([19]), new Buffer('BitTorrent protocol'), new Buffer(8), new Buffer(IH, 'hex'), new Buffer(ID)]);

var seeder = function(port, cb) {
	var sockets = [];
	var server = net.createServer(function(c) {
		sockets.push(c);
		c.on('error', function() {});
		c.once('data', function() { c.write(HANDSHAKE); });
	});
	server.sockets = sockets;
	server.down = function() {
		server.close();
		sockets.splice(0).forEach(function(c) { c.destroy(); });
	};
	server.listen(port, '127.0.0.1', function() { cb(server, '127.0.0.1:' + server.address().port); });
};

// Dials for which match(port) is true fail as if there were no network
var noNetwork = function(match) {
	var connect = net.connect;
	net.connect = function(port, host) {
		if (!match(port)) return connect.apply(net, arguments);
		var c = connect.call(net, 1, '127.0.0.1'); // refused, but claims something else
		var emit = c.emit;
		c.emit = function(name, err) {
			if (name === 'error') err.code = 'ENETUNREACH';
			return emit.apply(this, arguments);
		};
		return c;
	};
	return function() { net.connect = connect; };
};

// Stands for a uTP module: every dial goes to one TCP port instead
var fakeUtp = function(port, connect, silent) {
	return {
		dials: 0,
		connect: function() {
			this.dials++;
			var c = (connect || net.connect).call(net, port, '127.0.0.1');
			var emit = c.emit;
			c.emit = function(name, err) {
				if (name === 'error' && !silent) err.code = 'UTP_ECONNREFUSED';
				return emit.apply(this, arguments);
			};
			return c;
		}
	};
};

var tests = {
	'a disconnect takes one retry and queues the peer once': function(done) {
		seeder(0, function(server, addr) {
			var swarm = new Swarm(IH, ID, {size: 5});
			swarm.add(addr);
			swarm.once('wire', function(wire) {
				realSetTimeout(function() {
					wire.destroy();
					swarm.pause();
					realSetTimeout(function() {
						assert.equal(swarm._peers[addr].retries, 1);
						assert.equal(swarm.queued, 1);
						swarm.remove(addr);
						assert.equal(swarm.queued, 0);
						server.down();
						swarm.destroy();
						done();
					}, 1000); // all three of the old retries
				}, 50);
			});
		});
	},
	'a peer that is away longer than the first three retries is found again': function(done) {
		seeder(0, function(server, addr) {
			var swarm = new Swarm(IH, ID, {size: 5});
			swarm.add(addr);
			swarm.once('wire', function() {
				server.down();
				realSetTimeout(function() {
					seeder(+addr.split(':')[1], function(again) {
						swarm.once('wire', function() {
							again.down();
							swarm.destroy();
							done();
						});
					});
				}, 1500); // stands for 30 s
			});
		});
	},
	'resume() fills all slots': function(done) {
		seeder(0, function(server) {
			seeder(0, function(server2) {
				seeder(0, function(server3) {
					var swarm = new Swarm(IH, ID, {size: 2});
					swarm.pause();
					[server, server2, server3].forEach(function(s) { swarm.add('127.0.0.1:' + s.address().port); });
					assert.equal(swarm.connections.length, 0);
					swarm.resume();
					assert.equal(swarm.connections.length, 2);
					assert.equal(swarm.queued, 1);
					[server, server2, server3].forEach(function(s) { s.down(); });
					swarm.destroy();
					done();
				});
			});
		});
	},
	'having no network does not use up peers': function(done) {
		var dials = 0;
		var restore = noNetwork(function() { dials++; return true; });
		seeder(0, function(server, addr) {
			var swarm = new Swarm(IH, ID, {size: 5});
			swarm.add(addr); // never connected before
			realSetTimeout(function() {
				assert(dials >= 2 && dials <= 4, 'dials ' + dials);
				restore();
				swarm.once('wire', function() {
					server.down();
					swarm.destroy();
					done();
				});
			}, 1300);
		});
	},
	'with no network for longer, a peer that never worked is forgotten': function(done) {
		var restore = noNetwork(function() { return true; });
		var timeout = global.setTimeout;
		global.setTimeout = function(fn, ms) { return realSetTimeout(fn, ms === 10000 ? 1 : ms); };
		var swarm = new Swarm(IH, ID, {size: 5});
		swarm.add('224.0.0.1:6881');
		realSetTimeout(function() {
			restore();
			global.setTimeout = timeout;
			assert.equal(swarm.tries, 31);
			assert.equal(Object.keys(swarm._peers).length, 0);
			swarm.destroy();
			done();
		}, 1000);
	},
	'an unreachable address is forgotten at once while another peer works': function(done) {
		seeder(0, function(server, addr) {
			var restore = noNetwork(function(port) { return +port === 6881; });
			var swarm = new Swarm(IH, ID, {size: 5});
			swarm.add(addr);
			swarm.once('wire', function() {
				swarm.add('224.0.0.1:6881');
				realSetTimeout(function() {
					restore();
					assert.deepEqual(Object.keys(swarm._peers), [addr]);
					server.down();
					swarm.destroy();
					done();
				}, 200);
			});
		});
	},
	'a peer found again is dialled without waiting, but not many times in a row': function(done) {
		seeder(0, function(server, addr) {
			var swarm = new Swarm(IH, ID, {size: 5});
			swarm.add(addr);
			swarm.once('wire', function() {
				swarm._peers[addr].retries = 6; // the next wait is 5 min, 15 s here
				server.down();
				realSetTimeout(function() {
					var tries = swarm.tries;
					swarm.add(addr);
					assert.equal(swarm.tries, tries, 'too soon');
					realSetTimeout(function() {
						swarm.add(addr);
						swarm.add(addr);
						assert.equal(swarm.tries, tries + 1);
						realSetTimeout(function() {
							swarm.add(addr);
							assert.equal(swarm.tries, tries + 1);
							assert.equal(swarm._peers[addr].retries, 7); // as before
							swarm.destroy();
							done();
						}, 200);
					}, 1600); // stands for 32 s
				}, 100);
			});
		});
	},
	'uTP: a peer that refuses TCP is reached at once, and stays on uTP': function(done) {
		seeder(0, function(server, addr) {
			var utp = fakeUtp(+addr.split(':')[1]);
			var swarm = new Swarm(IH, ID, {size: 5, utp: utp});
			swarm.add('127.0.0.1:1');
			swarm.once('wire', function(wire) {
				var peer = swarm._peers['127.0.0.1:1'];
				assert.equal(peer.transport, 'utp');
				assert.equal(utp.dials, 1);
				assert.equal(swarm.tries, 2);
				wire.destroy();
				swarm.once('wire', function() {
					assert.equal(utp.dials, 2);
					assert.equal(swarm.tries, 3);
					server.down();
					swarm.destroy();
					done();
				});
			});
		});
	},
	'uTP: not used for peers that work over TCP, nor while others are waiting': function(done) {
		seeder(0, function(server, addr) {
			var utp = fakeUtp(2, net.connect);
			var swarm = new Swarm(IH, ID, {size: 1, utp: utp});
			var order = [];
			var connect = net.connect;
			net.connect = function(port) { order.push('tcp ' + port); return connect.apply(net, arguments); };
			var utpConnect = utp.connect;
			utp.connect = function(port) { order.push('utp ' + port); return utpConnect.apply(utp, arguments); };
			['127.0.0.1:1', '127.0.0.1:2', '127.0.0.1:3'].forEach(function(a) { swarm.add(a); });
			realSetTimeout(function() {
				assert.deepEqual(order, ['tcp 1', 'tcp 2', 'tcp 3', 'utp 1', 'utp 2', 'utp 3']);
				assert.equal(Object.keys(swarm._peers).length, 0);
				swarm.add(addr);
				swarm.once('wire', function() {
					realSetTimeout(function() {
						net.connect = connect;
						assert.equal(utp.dials, 3);
						server.down();
						swarm.destroy();
						done();
					}, 700);
				});
			}, 500);
		});
	},
	'uTP: joins after 500 ms of silence, and the loser is closed': function(done) {
		seeder(0, function(server, addr) {
			var silent = net.createServer(function() {});
			silent.listen(0, '127.0.0.1', function() {
				var connect = net.connect;
				var slow = '127.0.0.1:' + silent.address().port;
				net.connect = function() { // never gets through
					var c = connect.apply(net, arguments);
					var emit = c.emit;
					c.emit = function(name) { return name === 'connect' ? false : emit.apply(this, arguments); };
					return c;
				};
				var utp = fakeUtp(+addr.split(':')[1], connect);
				var swarm = new Swarm(IH, ID, {size: 5, utp: utp, connectTimeout: 60000});
				var t = realNow();
				swarm.add(slow);
				swarm.once('wire', function() {
					assert(realNow() - t > 450 && realNow() - t < 900, 'after ' + (realNow() - t));
					realSetTimeout(function() {
						net.connect = connect;
						assert.equal(swarm.connections.length, 1);
						assert.equal(swarm.wires.length, 1);
						assert.equal(swarm._peers[slow].dials.length, 1);
						assert.equal(swarm.queued, 0);
						silent.close();
						server.down();
						swarm.destroy();
						done();
					}, 100);
				});
			});
		});
	},
	'uTP: at most 5 dials a second after the first 20': function(done) {
		var utp = fakeUtp(2, net.connect, true);
		var swarm = new Swarm(IH, ID, {size: 50, utp: utp});
		var connect = net.connect;
		net.connect = function() { return connect.call(net, 1, '127.0.0.1'); };
		Swarm.utpBudget.left = 20;
		Swarm.utpBudget.at = Date.now();
		for (var i = 1; i <= 60; i++) swarm.add('127.0.0.' + i + ':1');
		realSetTimeout(function() {
			assert(utp.dials >= 20 && utp.dials < 35, 'at first ' + utp.dials);
			realSetTimeout(function() {
				net.connect = connect;
				assert.equal(utp.dials, 60);
				assert.equal(Object.keys(swarm._peers).length, 0);
				swarm.destroy();
				done();
			}, 1500);
		}, 100); // stands for 2 s
	},
	'uTP: rests after 300 dials without an answer, but only if TCP works': function(done) {
		var health = Swarm.utpHealth;
		var utp = fakeUtp(2, net.connect, true);
		var swarm = new Swarm(IH, ID, {size: 50, utp: utp});
		var connect = net.connect;
		net.connect = function() { return connect.call(net, 1, '127.0.0.1'); };
		var add = function(net) {
			health.unanswered = 250;
			for (var i = 1; i <= 80; i++) swarm.add('127.0.' + net + '.' + i + ':1');
		};
		health.tcpWorked = false;
		add(1);
		realSetTimeout(function() {
			assert.equal(utp.dials, 80);
			assert.equal(health.offUntil, 0);
			health.tcpWorked = true;
			add(2);
			realSetTimeout(function() {
				net.connect = connect;
				assert(health.offUntil > Date.now());
				assert(utp.dials >= 130 && utp.dials < 160, 'dials ' + utp.dials);
				assert.equal(Object.keys(swarm._peers).length, 0);
				health.offUntil = 0;
				swarm.destroy();
				done();
			}, 1500);
		}, 1500);
	},
	'a peer that never worked is still forgotten': function(done) {
		var swarm = new Swarm(IH, ID, {size: 5});
		swarm.add('127.0.0.1:1');
		realSetTimeout(function() {
			assert.equal(Object.keys(swarm._peers).length, 0);
			swarm.destroy();
			done();
		}, 300);
	}
};

var names = Object.keys(tests);
(function next() {
	var name = names.shift();
	if (!name) process.exit(process.exitCode || 0);
	var timer = realSetTimeout(function() { console.log('FAILED (timeout)', name); process.exitCode = 1; next(); }, 6000);
	try {
		tests[name](function() { clearTimeout(timer); console.log('ok', name); next(); });
	} catch (err) { clearTimeout(timer); console.log('FAILED', name, err.message); process.exitCode = 1; next(); }
}());
process.on('uncaughtException', function(err) { console.log('FAILED', err.message); process.exit(1); });
