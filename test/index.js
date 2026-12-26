// Plain asserts, real sockets on loopback. Timers longer than a second run 20 times faster
var assert = require('assert');
var net = require('net');
var realSetTimeout = global.setTimeout;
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
		var connect = net.connect;
		var dials = 0;
		net.connect = function() {
			dials++;
			var c = connect.call(net, 1, '127.0.0.1'); // refused, but claims something else
			var emit = c.emit;
			c.emit = function(name, err) {
				if (name === 'error') err.code = 'ENETUNREACH';
				return emit.apply(this, arguments);
			};
			return c;
		};
		seeder(0, function(server, addr) {
			var swarm = new Swarm(IH, ID, {size: 5});
			swarm.add(addr); // never connected before
			realSetTimeout(function() {
				assert(dials >= 2 && dials <= 4, 'dials ' + dials);
				net.connect = connect;
				swarm.once('wire', function() {
					server.down();
					swarm.destroy();
					done();
				});
			}, 1300);
		});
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
