var net = require('net');
var fifo = require('fifo');
var once = require('once');
var speedometer = require('speedometer');
var peerWireProtocol = require('peer-wire-protocol');
var EventEmitter = require('events').EventEmitter;
var util = require('util');

var HANDSHAKE_TIMEOUT = 25000;
var CONNECTION_TIMEOUT = 3000;
// Waits before dialling a peer that worked before. About an hour in total, so that a peer (or our own network) can be away for a while
var RECONNECT_WAIT = [4000, 8000, 12000, 30000, 60000, 120000, 300000, 600000, 600000, 600000, 600000, 600000];
// A waiting peer that is found again is dialled right away, but not sooner than this: one DHT lookup reports the same peer many times
var REDISCOVER_AFTER = 30000;
// Without any working peer, these mean that we have no network ourselves, e.g. right after waking up, and say nothing about the peer.
// Junk addresses (multicast etc.) give them too, hence the limit
var OFFLINE_ERRORS = ['ENETUNREACH', 'ENETDOWN', 'EADDRNOTAVAIL'];
var OFFLINE_WAIT = 10000;
var OFFLINE_RETRIES = 30;
// How long TCP gets before uTP is tried next to it
var UTP_DELAY = 500;
var UTP_CONNECTION_TIMEOUT = 4000; // the third SYN goes out after 2 s
// Peers waiting for a try over uTP; more than this are forgotten, like any peer that doesn't answer
var UTP_QUEUE = 200;
// This many dials over uTP in a row without any answer, not even a refusal, while TCP works: the network probably blocks UDP, so leave it
// for a while. Of random peers that fail over TCP about 1 in 15 answers, but all peers of one old torrent can be dead, hence the high number
var UTP_GIVE_UP = 300;
var UTP_PAUSE = 30 * 60 * 1000;
// New dials over uTP per second, for all swarms together, after a first burst. Every dial is an entry in the router's NAT table, UDP entries
// stay there for minutes, and cheap routers choke on a few thousand of them
var UTP_RATE = 5;
var UTP_BURST = 20;
var UTP_REFUSALS = ['UTP_ECONNREFUSED', 'UTP_ECONNRESET'];
var DEFAULT_SIZE = 100;
// The longest legitimate one is the bitfield, one bit per piece
var MAX_MESSAGE_SIZE = 4 * 1024 * 1024;

// Shared by all swarms, since it's about the network
var utpHealth = {unanswered: 0, tcpWorked: false, offUntil: 0};
var utpBudget = {left: UTP_BURST, at: 0};
var takeUtpDial = function() {
	var now = Date.now();
	utpBudget.left = Math.min(UTP_BURST, utpBudget.left + Math.max(0, now - utpBudget.at) / 1000 * UTP_RATE);
	utpBudget.at = now;
	if (utpBudget.left < 1) return false;
	utpBudget.left--;
	return true;
};
var onutpresult = function(answered) {
	if (!answered && ++utpHealth.unanswered < UTP_GIVE_UP) return;
	if (!answered && utpHealth.tcpWorked) utpHealth.offUntil = Date.now() + UTP_PAUSE;
	utpHealth.unanswered = 0;
	utpHealth.tcpWorked = false;
};

var logged = 0;

var toBuffer = function(str, encoding) {
	return Buffer.isBuffer(str) ? str : new Buffer(str, encoding);
};

var toAddress = function(wire) {
	if (typeof wire === 'string') return wire;
	return wire.peerAddress;
};

var onwire = function(swarm, connection, onhandshake, isServer, timeout) {
	var wire = peerWireProtocol(swarm._pwp);

	// Anyone can send us anything: drop a peer whose message we can't handle, and don't keep a message of up to 4 GB in memory
	// until it is complete
	var parse = wire._parse;
	var write = wire._write;
	wire._parse = function(size, parser) {
		if (size > MAX_MESSAGE_SIZE && size !== Number.MAX_VALUE) throw new Error('message too long');
		parse.call(wire, size, parser);
	};
	wire._write = function(data, encoding, callback) {
		var called = false;
		var done = function(err) {
			called = true;
			callback(err);
		};
		try {
			write.call(wire, data, encoding, done);
		} catch (err) {
			// could also be a mistake of ours, in a handler of the message
			if (logged++ < 5) console.error('peer dropped: ' + (err && err.stack));
			connection.destroy();
			if (!called) done();
		}
	};

	var destroy = function() {
		connection.destroy();
		connection.emit('timeout');
	};

	var connectTimeout = !isServer && setTimeout(destroy, timeout || swarm.connectTimeout);
	var handshakeTimeout = setTimeout(destroy, swarm.handshakeTimeout);

	if (handshakeTimeout.unref) handshakeTimeout.unref();
	if (connectTimeout.unref) connectTimeout.unref();

	connection.on('connect', function() {
		clearTimeout(connectTimeout);
	});

	wire.once('handshake', function(infoHash, peerId) {
		clearTimeout(handshakeTimeout);
		onhandshake(infoHash, peerId);
	});

	connection.on('end', function() {
		connection.destroy();
	});

	connection.on('error', function() {
		connection.destroy();
	});

	connection.on('close', function() {
		clearTimeout(connectTimeout);
		clearTimeout(handshakeTimeout);
		wire.destroy();
	});

	connection.pipe(wire).pipe(connection);
	return wire;
};

var pools = {};

var leave = function(port, swarm) {
	if (!pools[port]) return;
	delete pools[port].swarms[swarm.infoHash.toString('hex')];

	if (Object.keys(pools[port].swarms).length) return;
	pools[port].servers.forEach(function(server) {
		server.close();
	});
	delete pools[port];
};

var join = function(port, swarm) {
	var pool = pools[port];

	if (!pool) {
		var swarms = {};
		var servers = [];

		var onconnection = function(connection) {
			var wire = onwire(swarm, connection, function(infoHash, peerId) {
				var swarm = swarms[infoHash.toString('hex')];
				if (!swarm) return connection.destroy();
				swarm._onincoming(connection, wire);
			}, true);
		}

		servers.push(net.createServer(onconnection));

		var loop = function(i) {
			if (i < servers.length) return servers[i].listen(port, loop.bind(null, i+1))
			pool.listening = true;
			Object.keys(swarms).forEach(function(infoHash) {
				swarms[infoHash].emit('listening');
			});
		}

		loop(0)

		pool = pools[port] = {
			servers: servers,
			swarms: swarms,
			listening: false
		};
	}

	var infoHash = swarm.infoHash.toString('hex');

	if (pool.listening) {
		process.nextTick(function() {
			swarm.emit('listening');
		});
	}
	if (pool.swarms[infoHash]) {
		process.nextTick(function() {
			swarm.emit('error', new Error('port and info hash already in use'));
		});
		return;
	}

	pool.swarms[infoHash] = swarm;
};

var Swarm = function(infoHash, peerId, options) {
	if (!(this instanceof Swarm)) return new Swarm(infoHash, peerId, options);
	EventEmitter.call(this);

	options = options || {};
	this.handshake = options.handshake;

	this.port = 0;
	this.size = options.size || DEFAULT_SIZE;
	this.utp = options.utp || null; // a module with connect(port, host), only used to dial out
	this.handshakeTimeout = options.handshakeTimeout || HANDSHAKE_TIMEOUT;
	this.connectTimeout = options.connectTimeout || CONNECTION_TIMEOUT;
	
	this.infoHash = toBuffer(infoHash, 'hex');
	this.peerId = toBuffer(peerId, 'utf-8');

	this.downloaded = 0;
	this.uploaded = 0;
	this.connections = [];
	this.wires = [];
	this.paused = false;
	
	this.tries = 0;

	this.uploaded = 0;
	this.downloaded = 0;

	this.downloadSpeed = speedometer();
	this.uploadSpeed = speedometer();

	this._destroyed = false;
	this._queues = [fifo()];
	this._utpTimer = null;
	this._utpQueue = fifo(); // failed over TCP; not part of `queued`, so the search for better peers goes on
	this._peers = {};
	this._pwp = {speed:options.speed};
};

util.inherits(Swarm, EventEmitter);

Swarm.prototype.__defineGetter__('queued', function() {
	return this._queues.reduce(function(prev, queue) {
		return prev + queue.length;
	}, 0);
});

Swarm.prototype.pause = function() {
	this.paused = true;
	this.emit("pause");
};

Swarm.prototype.resume = function() {
	this.paused = false;
	this.emit("resume");
	this._drain();
};

Swarm.prototype.priority = function(addr, level) {
	addr = toAddress(addr);
	var peer = this._peers[addr];

	if (!peer) return 0;
	if (typeof level !== 'number' || peer.priority === level) return level;

	if (!this._queues[level]) this._queues[level] = fifo();

	if (peer.node && peer.node.list !== this._utpQueue) {
		this._queues[peer.priority].remove(peer.node);
		peer.node = this._queues[level].push(addr);
	}

	return peer.priority = level;
};

Swarm.prototype.add = function(addr) {
	if (this._destroyed) return;
	if (this._peers[addr]) return this._rediscovered(addr, this._peers[addr]);

	var port = Number(addr.split(':')[1]);
	if (!(port > 0 && port < 65535)) return;

	this._peers[addr] = {
		node: this._queues[0].push(addr),
		wire: null, // the working connection
		dials: [], // all of them, also those still connecting
		transport: null, // what worked
		tcpFailed: false,
		utpTried: false,
		timeout: null,
		reconnect: false,
		priority: 0,
		retries: 0,
		offlineRetries: 0,
		waitingSince: 0,
	};

	this._drain();
};

Swarm.prototype._rediscovered = function(addr, peer) {
	if (!peer.timeout || peer.wire || peer.node || Date.now() - peer.waitingSince < REDISCOVER_AFTER) return;
	clearTimeout(peer.timeout);
	peer.timeout = null;
	if (peer.retries) peer.retries--; // this dial is not one of its retries
	this._repush(addr, peer);
};

Swarm.prototype.remove = function(addr) {
	this._remove(toAddress(addr));
	this._drain();
};

Swarm.prototype.listen = function(port, onlistening) {
	if (onlistening) this.once('listening', onlistening);
	this.port = port;
	join(this.port, this);
};

Swarm.prototype.destroy = function() {
	this._destroyed = true;
	clearTimeout(this._utpTimer);

	var self = this;
	Object.keys(this._peers).forEach(function(addr) {
		self._remove(addr);
	});

	this.wires.forEach(function (wire) {
		wire.destroy();
		wire.removeAllListeners();
	});

	leave(this.port, this);
	process.nextTick(function() {
		self.emit('close');
		self.removeAllListeners(); // after the last close has been handled, it makes sense to removeAllListeners to avoid leaks
	});
};

Swarm.prototype._remove = function(addr) {
	var peer = this._peers[addr];
	if (!peer) return;
	delete this._peers[addr];
	if (peer.node && peer.node.list) peer.node.list.remove(peer.node);
	if (peer.timeout) clearTimeout(peer.timeout);
	peer.dials.slice().forEach(function(wire) { wire.destroy(); });
};

// Fills all free slots, not just one: several may have become free while paused
Swarm.prototype._drain = function() {
	var addr;
	while (!this._destroyed && !this.paused && this.connections.length < this.size && (addr = this._shift())) {
		var peer = this._peers[addr];
		if (!peer) continue;
		peer.node = null;
		if (peer.tcpFailed && !this._mayTryUtp(peer)) this._remove(addr);
		else if (peer.tcpFailed && !takeUtpDial()) { // nothing but uTP dials left at this point
			peer.node = this._utpQueue.unshift(addr);
			if (!this._utpTimer) this._utpTimer = setTimeout(this._drainUtp.bind(this), 1000 / UTP_RATE);
			return;
		} else this._connect(addr, peer, peer.tcpFailed ? 'utp' : peer.transport || 'tcp');
	}
};

Swarm.prototype._drainUtp = function() {
	this._utpTimer = null;
	this._drain();
};

// uTP is the last resort: only for a peer that never worked over TCP, and only while no other peer is waiting to be tried
Swarm.prototype._mayTryUtp = function(peer) {
	return !!this.utp && !peer.transport && !peer.utpTried && Date.now() >= utpHealth.offUntil;
};

Swarm.utpBudget = utpBudget;
Swarm.utpHealth = utpHealth; // for tests and statistics

Swarm.prototype._connect = function(addr, peer, transport) {
	var self = this;
	var parts = addr.split(':');
	var offline = false;
	var answered = false;
	var timer = null;

	self.tries++;
	if (peer.timeout) clearTimeout(peer.timeout);
	peer.node = null;
	peer.timeout = null;

	var connection = transport === 'utp' ? this.utp.connect(parts[1], parts[0]) : net.connect(parts[1], parts[0]);

	if (transport === 'utp') peer.utpTried = true;
	else if (this._mayTryUtp(peer)) {
		// No answer yet? Almost every peer that answers over TCP does so by now, so don't wait for the timeout if we have nothing else to do
		timer = setTimeout(function() {
			timer = null;
			if (self._destroyed || self.paused || self._peers[addr] !== peer || self.queued || self.connections.length >= self.size) return;
			if (self._mayTryUtp(peer) && takeUtpDial()) self._connect(addr, peer, 'utp');
		}, UTP_DELAY);
		if (timer.unref) timer.unref();
	}

	var wire = onwire(this, connection, function(infoHash) {
		if (infoHash.toString('hex') !== self.infoHash.toString('hex')) return connection.destroy();
		if (peer.wire || self._peers[addr] !== peer) return connection.destroy(); // the other transport was faster
		peer.wire = wire;
		peer.transport = transport;
		peer.tcpFailed = false;
		if (transport === 'tcp') utpHealth.tcpWorked = true;
		peer.reconnect = true;
		peer.retries = 0;
		peer.offlineRetries = 0;
		peer.dials.slice().forEach(function(other) {
			if (other !== wire) other.destroy();
		});
		self._onwire(connection, wire);
	}, false, transport === 'utp' && UTP_CONNECTION_TIMEOUT);

	connection.on('connect', function() {
		answered = true;
		clearTimeout(timer);
	});
	connection.on('error', function(err) {
		if (err && OFFLINE_ERRORS.indexOf(err.code) !== -1) offline = true;
		if (err && UTP_REFUSALS.indexOf(err.code) !== -1) answered = true;
	});

	// Once: the wire emits 'close' for every destroy(), up to three times per disconnect. Each one used to take a retry and to queue
	// the peer again; the extra entries outlived the peer and kept `queued` above zero
	wire.once('close', function() {
		clearTimeout(timer);
		connection.destroy(); // destroying a wire only ends the connection, and a silent peer would keep its slot
		peer.dials.splice(peer.dials.indexOf(wire), 1);
		if (peer.wire === wire) peer.wire = null;
		if (self._destroyed || self._peers[addr] !== peer) return;
		if (transport === 'utp' && !peer.wire) onutpresult(answered);
		if (peer.wire || peer.dials.length || peer.node) return; // connected, or still trying, over the other transport

		peer.waitingSince = Date.now();
		if (offline && !self.wires.length && peer.offlineRetries < OFFLINE_RETRIES) {
			peer.offlineRetries++;
			peer.utpTried = peer.tcpFailed = false;
			peer.timeout = setTimeout(self._repush.bind(self, addr, peer), OFFLINE_WAIT);
			return;
		}
		if (transport === 'tcp' && self._mayTryUtp(peer) && self._utpQueue.length < UTP_QUEUE) {
			peer.tcpFailed = true;
			peer.node = self._utpQueue.push(addr);
			return; // the connection's 'close' calls _drain()
		}
		if (!peer.reconnect || peer.retries >= RECONNECT_WAIT.length) return self._remove(addr);
		peer.timeout = setTimeout(self._repush.bind(self, addr, peer), RECONNECT_WAIT[peer.retries++]);
	});

	peer.dials.push(wire);
	self._onconnection(connection);

	wire.peerAddress = addr;
	wire.handshake(this.infoHash, this.peerId, this.handshake);
};

Swarm.prototype._repush = function(addr, peer) {
	peer.node = this._queues[peer.priority].push(addr);
	this._drain();
};

Swarm.prototype._shift = function() {
	for (var i = this._queues.length-1; i >= 0; i--) {
		if (this._queues[i] && this._queues[i].length) return this._queues[i].shift();
	}
	return this._utpQueue.shift();
};

Swarm.prototype._onincoming = function(connection, wire) {
	wire.peerAddress = connection.address().address + ':' + connection.address().port;
	wire.handshake(this.infoHash, this.peerId, this.handshake);

	this._onconnection(connection);
	this._onwire(connection, wire);
};

Swarm.prototype._onconnection = function(connection) {
	var self = this;

	connection.once('close', function() {
		self.connections.splice(self.connections.indexOf(connection), 1);
		self._drain();
	});

	this.connections.push(connection);
};

Swarm.prototype._onwire = function(connection, wire) {
	var self = this;

	wire.on('download', function(downloaded) {
		self.downloaded += downloaded;
		self.downloadSpeed(downloaded);
		self.emit('download', downloaded);
	});

	wire.on('upload', function(uploaded) {
		self.uploaded += uploaded;
		self.uploadSpeed(uploaded);
		self.emit('upload', uploaded);
	});

	var cleanup = once(function() {
		self.emit('wire-disconnect', wire, connection);
		self.wires.splice(self.wires.indexOf(wire), 1);
		wire.setKeepAlive(false);
		connection.destroy();
	});

	connection.on('close', cleanup);
	connection.on('error', cleanup);
	connection.on('end', cleanup);
	wire.on('end', cleanup);
	wire.on('close', cleanup);
	wire.on('finish', cleanup);

	wire.setKeepAlive(true); // most peers hang up after two silent minutes, e.g. while the player is paused
	this.wires.push(wire);
	this.emit('wire', wire, connection);
};

module.exports = Swarm;
