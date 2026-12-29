"use strict";
var __create = Object.create;
var __defProp = Object.defineProperty;
var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
var __getOwnPropNames = Object.getOwnPropertyNames;
var __getProtoOf = Object.getPrototypeOf;
var __hasOwnProp = Object.prototype.hasOwnProperty;
var __commonJS = (cb, mod) => function __require() {
  try {
    return mod || (0, cb[__getOwnPropNames(cb)[0]])((mod = { exports: {} }).exports, mod), mod.exports;
  } catch (e) {
    throw mod = 0, e;
  }
};
var __export = (target, all) => {
  for (var name in all)
    __defProp(target, name, { get: all[name], enumerable: true });
};
var __copyProps = (to, from, except, desc) => {
  if (from && typeof from === "object" || typeof from === "function") {
    for (let key of __getOwnPropNames(from))
      if (!__hasOwnProp.call(to, key) && key !== except)
        __defProp(to, key, { get: () => from[key], enumerable: !(desc = __getOwnPropDesc(from, key)) || desc.enumerable });
  }
  return to;
};
var __toESM = (mod, isNodeMode, target) => (target = mod != null ? __create(__getProtoOf(mod)) : {}, __copyProps(
  // If the importer is in node compatibility mode or this is not an ESM
  // file that has been converted to a CommonJS file using a Babel-
  // compatible transform (i.e. "__esModule" has not been set), then set
  // "default" to the CommonJS "module.exports" for node compatibility.
  isNodeMode || !mod || !mod.__esModule ? __defProp(target, "default", { value: mod, enumerable: true }) : target,
  mod
));

// node_modules/ws/lib/constants.js
var require_constants = __commonJS({
  "node_modules/ws/lib/constants.js"(exports2, module2) {
    "use strict";
    var BINARY_TYPES = ["nodebuffer", "arraybuffer", "fragments"];
    var hasBlob = typeof Blob !== "undefined";
    if (hasBlob) BINARY_TYPES.push("blob");
    module2.exports = {
      BINARY_TYPES,
      CLOSE_TIMEOUT: 3e4,
      EMPTY_BUFFER: Buffer.alloc(0),
      GUID: "258EAFA5-E914-47DA-95CA-C5AB0DC85B11",
      hasBlob,
      kForOnEventAttribute: /* @__PURE__ */ Symbol("kIsForOnEventAttribute"),
      kListener: /* @__PURE__ */ Symbol("kListener"),
      kStatusCode: /* @__PURE__ */ Symbol("status-code"),
      kWebSocket: /* @__PURE__ */ Symbol("websocket"),
      NOOP: () => {
      }
    };
  }
});

// node_modules/ws/lib/buffer-util.js
var require_buffer_util = __commonJS({
  "node_modules/ws/lib/buffer-util.js"(exports2, module2) {
    "use strict";
    var { websocketMask, websocketUnmask } = require("http");
    var {
      types: { isAnyArrayBuffer }
    } = require("util");
    var { EMPTY_BUFFER } = require_constants();
    var FastBuffer = Buffer[Symbol.species];
    function concat(list, totalLength) {
      if (list.length === 0) return EMPTY_BUFFER;
      if (list.length === 1) return list[0];
      const target = Buffer.allocUnsafe(totalLength);
      let offset = 0;
      for (let i2 = 0; i2 < list.length; i2++) {
        const buf = list[i2];
        target.set(buf, offset);
        offset += buf.length;
      }
      if (offset < totalLength) {
        return new FastBuffer(target.buffer, target.byteOffset, offset);
      }
      return target;
    }
    function _mask(source, mask, output, offset, length) {
      for (let i2 = 0; i2 < length; i2++) {
        output[offset + i2] = source[i2] ^ mask[i2 & 3];
      }
    }
    function _unmask(buffer, mask) {
      for (let i2 = 0; i2 < buffer.length; i2++) {
        buffer[i2] ^= mask[i2 & 3];
      }
    }
    function toArrayBuffer(buf) {
      if (buf.length === buf.buffer.byteLength) {
        return buf.buffer;
      }
      return buf.buffer.slice(buf.byteOffset, buf.byteOffset + buf.length);
    }
    function toBuffer(data2) {
      toBuffer.readOnly = true;
      if (Buffer.isBuffer(data2)) return data2;
      let buf;
      if (isAnyArrayBuffer(data2)) {
        buf = new FastBuffer(data2);
      } else if (ArrayBuffer.isView(data2)) {
        buf = new FastBuffer(data2.buffer, data2.byteOffset, data2.byteLength);
      } else {
        buf = Buffer.from(data2);
        toBuffer.readOnly = false;
      }
      return buf;
    }
    module2.exports = {
      concat,
      mask: _mask,
      toArrayBuffer,
      toBuffer,
      unmask: _unmask
    };
    if (websocketMask) {
      module2.exports.mask = function(source, mask, output, offset, length) {
        if (length < 24) _mask(source, mask, output, offset, length);
        else websocketMask(source, mask, output, offset, length);
      };
      module2.exports.unmask = function(buffer, mask) {
        if (buffer.length < 24) _unmask(buffer, mask);
        else websocketUnmask(buffer, mask);
      };
    } else if (!process.env.WS_NO_BUFFER_UTIL) {
      try {
        const bufferUtil = require("bufferutil");
        module2.exports.mask = function(source, mask, output, offset, length) {
          if (length < 48) _mask(source, mask, output, offset, length);
          else bufferUtil.mask(source, mask, output, offset, length);
        };
        module2.exports.unmask = function(buffer, mask) {
          if (buffer.length < 32) _unmask(buffer, mask);
          else bufferUtil.unmask(buffer, mask);
        };
      } catch (e) {
      }
    }
  }
});

// node_modules/ws/lib/limiter.js
var require_limiter = __commonJS({
  "node_modules/ws/lib/limiter.js"(exports2, module2) {
    "use strict";
    var kDone = /* @__PURE__ */ Symbol("kDone");
    var kRun = /* @__PURE__ */ Symbol("kRun");
    var Limiter = class {
      /**
       * Creates a new `Limiter`.
       *
       * @param {Number} [concurrency=Infinity] The maximum number of jobs allowed
       *     to run concurrently
       */
      constructor(concurrency) {
        this[kDone] = () => {
          this.pending--;
          this[kRun]();
        };
        this.concurrency = concurrency || Infinity;
        this.jobs = [];
        this.pending = 0;
      }
      /**
       * Adds a job to the queue.
       *
       * @param {Function} job The job to run
       * @public
       */
      add(job) {
        this.jobs.push(job);
        this[kRun]();
      }
      /**
       * Removes a job from the queue and runs it if possible.
       *
       * @private
       */
      [kRun]() {
        if (this.pending === this.concurrency) return;
        if (this.jobs.length) {
          const job = this.jobs.shift();
          this.pending++;
          job(this[kDone]);
        }
      }
    };
    module2.exports = Limiter;
  }
});

// node_modules/ws/lib/permessage-deflate.js
var require_permessage_deflate = __commonJS({
  "node_modules/ws/lib/permessage-deflate.js"(exports2, module2) {
    "use strict";
    var zlib2 = require("zlib");
    var bufferUtil = require_buffer_util();
    var Limiter = require_limiter();
    var { kStatusCode } = require_constants();
    var FastBuffer = Buffer[Symbol.species];
    var TRAILER = Buffer.from([0, 0, 255, 255]);
    var kPerMessageDeflate = /* @__PURE__ */ Symbol("permessage-deflate");
    var kTotalLength = /* @__PURE__ */ Symbol("total-length");
    var kCallback = /* @__PURE__ */ Symbol("callback");
    var kBuffers = /* @__PURE__ */ Symbol("buffers");
    var kError = /* @__PURE__ */ Symbol("error");
    var windowBitsRegex = /^(?:[89]|1[0-5])$/;
    var zlibLimiter;
    var PerMessageDeflate2 = class {
      /**
       * Creates a PerMessageDeflate instance.
       *
       * @param {Object} [options] Configuration options
       * @param {(Boolean|Number)} [options.clientMaxWindowBits] Advertise support
       *     for, or request, a custom client window size
       * @param {Boolean} [options.clientNoContextTakeover=false] Advertise/
       *     acknowledge disabling of client context takeover
       * @param {Number} [options.concurrencyLimit=10] The number of concurrent
       *     calls to zlib
       * @param {Boolean} [options.isServer=false] Create the instance in either
       *     server or client mode
       * @param {Number} [options.maxPayload=0] The maximum allowed message length
       * @param {(Boolean|Number)} [options.serverMaxWindowBits] Request/confirm the
       *     use of a custom server window size
       * @param {Boolean} [options.serverNoContextTakeover=false] Request/accept
       *     disabling of server context takeover
       * @param {Number} [options.threshold=1024] Size (in bytes) below which
       *     messages should not be compressed if context takeover is disabled
       * @param {Object} [options.zlibDeflateOptions] Options to pass to zlib on
       *     deflate
       * @param {Object} [options.zlibInflateOptions] Options to pass to zlib on
       *     inflate
       */
      constructor(options2) {
        this._options = options2 || {};
        this._threshold = this._options.threshold !== void 0 ? this._options.threshold : 1024;
        this._maxPayload = this._options.maxPayload | 0;
        this._isServer = !!this._options.isServer;
        this._deflate = null;
        this._inflate = null;
        this.params = null;
        if (!zlibLimiter) {
          const concurrency = this._options.concurrencyLimit !== void 0 ? this._options.concurrencyLimit : 10;
          zlibLimiter = new Limiter(concurrency);
        }
      }
      /**
       * @type {String}
       */
      static get extensionName() {
        return "permessage-deflate";
      }
      /**
       * Create an extension negotiation offer.
       *
       * @return {Object} Extension parameters
       * @public
       */
      offer() {
        const params = {};
        if (this._options.serverNoContextTakeover) {
          params.server_no_context_takeover = true;
        }
        if (this._options.clientNoContextTakeover) {
          params.client_no_context_takeover = true;
        }
        if (this._options.serverMaxWindowBits) {
          params.server_max_window_bits = this._options.serverMaxWindowBits;
        }
        if (this._options.clientMaxWindowBits) {
          params.client_max_window_bits = this._options.clientMaxWindowBits;
        } else if (this._options.clientMaxWindowBits == null) {
          params.client_max_window_bits = true;
        }
        return params;
      }
      /**
       * Accept an extension negotiation offer/response.
       *
       * @param {Array} configurations The extension negotiation offers/response
       * @return {Object} Accepted configuration
       * @public
       */
      accept(configurations) {
        configurations = this.normalizeParams(configurations);
        this.params = this._isServer ? this.acceptAsServer(configurations) : this.acceptAsClient(configurations);
        return this.params;
      }
      /**
       * Releases all resources used by the extension.
       *
       * @public
       */
      cleanup() {
        if (this._inflate) {
          this._inflate.close();
          this._inflate = null;
        }
        if (this._deflate) {
          const callback = this._deflate[kCallback];
          this._deflate.close();
          this._deflate = null;
          if (callback) {
            callback(
              new Error(
                "The deflate stream was closed while data was being processed"
              )
            );
          }
        }
      }
      /**
       *  Accept an extension negotiation offer.
       *
       * @param {Array} offers The extension negotiation offers
       * @return {Object} Accepted configuration
       * @private
       */
      acceptAsServer(offers) {
        const opts = this._options;
        const accepted = offers.find((params) => {
          if (opts.serverNoContextTakeover === false && params.server_no_context_takeover || params.server_max_window_bits && (opts.serverMaxWindowBits === false || typeof opts.serverMaxWindowBits === "number" && opts.serverMaxWindowBits > params.server_max_window_bits) || typeof opts.clientMaxWindowBits === "number" && (typeof params.client_max_window_bits === "number" ? opts.clientMaxWindowBits > params.client_max_window_bits : !params.client_max_window_bits)) {
            return false;
          }
          return true;
        });
        if (!accepted) {
          throw new Error("None of the extension offers can be accepted");
        }
        if (opts.serverNoContextTakeover) {
          accepted.server_no_context_takeover = true;
        }
        if (opts.clientNoContextTakeover) {
          accepted.client_no_context_takeover = true;
        }
        if (typeof opts.serverMaxWindowBits === "number") {
          accepted.server_max_window_bits = opts.serverMaxWindowBits;
        }
        if (typeof opts.clientMaxWindowBits === "number") {
          accepted.client_max_window_bits = opts.clientMaxWindowBits;
        } else if (accepted.client_max_window_bits === true || opts.clientMaxWindowBits === false) {
          delete accepted.client_max_window_bits;
        }
        return accepted;
      }
      /**
       * Accept the extension negotiation response.
       *
       * @param {Array} response The extension negotiation response
       * @return {Object} Accepted configuration
       * @private
       */
      acceptAsClient(response) {
        const params = response[0];
        if (this._options.clientNoContextTakeover === false && params.client_no_context_takeover) {
          throw new Error('Unexpected parameter "client_no_context_takeover"');
        }
        if (!params.client_max_window_bits) {
          if (typeof this._options.clientMaxWindowBits === "number") {
            params.client_max_window_bits = this._options.clientMaxWindowBits;
          }
        } else if (this._options.clientMaxWindowBits === false || typeof this._options.clientMaxWindowBits === "number" && params.client_max_window_bits > this._options.clientMaxWindowBits) {
          throw new Error(
            'Unexpected or invalid parameter "client_max_window_bits"'
          );
        }
        return params;
      }
      /**
       * Normalize parameters.
       *
       * @param {Array} configurations The extension negotiation offers/response
       * @return {Array} The offers/response with normalized parameters
       * @private
       */
      normalizeParams(configurations) {
        configurations.forEach((params) => {
          Object.keys(params).forEach((key) => {
            let value = params[key];
            if (value.length > 1) {
              throw new Error(`Parameter "${key}" must have only a single value`);
            }
            value = value[0];
            if (key === "client_max_window_bits") {
              if (value !== true) {
                if (!windowBitsRegex.test(value)) {
                  throw new TypeError(
                    `Invalid value for parameter "${key}": ${value}`
                  );
                }
                value = +value;
              } else if (!this._isServer) {
                throw new TypeError(
                  `Invalid value for parameter "${key}": ${value}`
                );
              }
            } else if (key === "server_max_window_bits") {
              if (!windowBitsRegex.test(value)) {
                throw new TypeError(
                  `Invalid value for parameter "${key}": ${value}`
                );
              }
              value = +value;
            } else if (key === "client_no_context_takeover" || key === "server_no_context_takeover") {
              if (value !== true) {
                throw new TypeError(
                  `Invalid value for parameter "${key}": ${value}`
                );
              }
            } else {
              throw new Error(`Unknown parameter "${key}"`);
            }
            params[key] = value;
          });
        });
        return configurations;
      }
      /**
       * Decompress data. Concurrency limited.
       *
       * @param {Buffer} data Compressed data
       * @param {Boolean} fin Specifies whether or not this is the last fragment
       * @param {Function} callback Callback
       * @public
       */
      decompress(data2, fin, callback) {
        zlibLimiter.add((done) => {
          this._decompress(data2, fin, (err2, result) => {
            done();
            callback(err2, result);
          });
        });
      }
      /**
       * Compress data. Concurrency limited.
       *
       * @param {(Buffer|String)} data Data to compress
       * @param {Boolean} fin Specifies whether or not this is the last fragment
       * @param {Function} callback Callback
       * @public
       */
      compress(data2, fin, callback) {
        zlibLimiter.add((done) => {
          this._compress(data2, fin, (err2, result) => {
            done();
            callback(err2, result);
          });
        });
      }
      /**
       * Decompress data.
       *
       * @param {Buffer} data Compressed data
       * @param {Boolean} fin Specifies whether or not this is the last fragment
       * @param {Function} callback Callback
       * @private
       */
      _decompress(data2, fin, callback) {
        const endpoint = this._isServer ? "client" : "server";
        if (!this._inflate) {
          const key = `${endpoint}_max_window_bits`;
          const windowBits = typeof this.params[key] !== "number" ? zlib2.Z_DEFAULT_WINDOWBITS : this.params[key];
          this._inflate = zlib2.createInflateRaw({
            ...this._options.zlibInflateOptions,
            windowBits
          });
          this._inflate[kPerMessageDeflate] = this;
          this._inflate[kTotalLength] = 0;
          this._inflate[kBuffers] = [];
          this._inflate.on("error", inflateOnError);
          this._inflate.on("data", inflateOnData);
        }
        this._inflate[kCallback] = callback;
        this._inflate.write(data2);
        if (fin) this._inflate.write(TRAILER);
        this._inflate.flush(() => {
          const err2 = this._inflate[kError];
          if (err2) {
            this._inflate.close();
            this._inflate = null;
            callback(err2);
            return;
          }
          const data3 = bufferUtil.concat(
            this._inflate[kBuffers],
            this._inflate[kTotalLength]
          );
          if (this._inflate._readableState.endEmitted) {
            this._inflate.close();
            this._inflate = null;
          } else {
            this._inflate[kTotalLength] = 0;
            this._inflate[kBuffers] = [];
            if (fin && this.params[`${endpoint}_no_context_takeover`]) {
              this._inflate.reset();
            }
          }
          callback(null, data3);
        });
      }
      /**
       * Compress data.
       *
       * @param {(Buffer|String)} data Data to compress
       * @param {Boolean} fin Specifies whether or not this is the last fragment
       * @param {Function} callback Callback
       * @private
       */
      _compress(data2, fin, callback) {
        const endpoint = this._isServer ? "server" : "client";
        if (!this._deflate) {
          const key = `${endpoint}_max_window_bits`;
          const windowBits = typeof this.params[key] !== "number" ? zlib2.Z_DEFAULT_WINDOWBITS : this.params[key];
          this._deflate = zlib2.createDeflateRaw({
            ...this._options.zlibDeflateOptions,
            windowBits
          });
          this._deflate[kTotalLength] = 0;
          this._deflate[kBuffers] = [];
          this._deflate.on("data", deflateOnData);
        }
        this._deflate[kCallback] = callback;
        this._deflate.write(data2);
        this._deflate.flush(zlib2.Z_SYNC_FLUSH, () => {
          if (!this._deflate) {
            return;
          }
          let data3 = bufferUtil.concat(
            this._deflate[kBuffers],
            this._deflate[kTotalLength]
          );
          if (fin) {
            data3 = new FastBuffer(data3.buffer, data3.byteOffset, data3.length - 4);
          }
          this._deflate[kCallback] = null;
          this._deflate[kTotalLength] = 0;
          this._deflate[kBuffers] = [];
          if (fin && this.params[`${endpoint}_no_context_takeover`]) {
            this._deflate.reset();
          }
          callback(null, data3);
        });
      }
    };
    module2.exports = PerMessageDeflate2;
    function deflateOnData(chunk) {
      this[kBuffers].push(chunk);
      this[kTotalLength] += chunk.length;
    }
    function inflateOnData(chunk) {
      this[kTotalLength] += chunk.length;
      if (this[kPerMessageDeflate]._maxPayload < 1 || this[kTotalLength] <= this[kPerMessageDeflate]._maxPayload) {
        this[kBuffers].push(chunk);
        return;
      }
      this[kError] = new RangeError("Max payload size exceeded");
      this[kError].code = "WS_ERR_UNSUPPORTED_MESSAGE_LENGTH";
      this[kError][kStatusCode] = 1009;
      this.removeListener("data", inflateOnData);
      this.reset();
    }
    function inflateOnError(err2) {
      this[kPerMessageDeflate]._inflate = null;
      if (this[kError]) {
        this[kCallback](this[kError]);
        return;
      }
      err2[kStatusCode] = 1007;
      this[kCallback](err2);
    }
  }
});

// node_modules/ws/lib/validation.js
var require_validation = __commonJS({
  "node_modules/ws/lib/validation.js"(exports2, module2) {
    "use strict";
    var { isUtf8 } = require("buffer");
    var { hasBlob } = require_constants();
    var tokenChars = [
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      // 0 - 15
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      // 16 - 31
      0,
      1,
      0,
      1,
      1,
      1,
      1,
      1,
      0,
      0,
      1,
      1,
      0,
      1,
      1,
      0,
      // 32 - 47
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      0,
      0,
      0,
      0,
      0,
      0,
      // 48 - 63
      0,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      // 64 - 79
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      0,
      0,
      0,
      1,
      1,
      // 80 - 95
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      // 96 - 111
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      0,
      1,
      0,
      1,
      0
      // 112 - 127
    ];
    function isValidStatusCode(code) {
      return code >= 1e3 && code <= 1014 && code !== 1004 && code !== 1005 && code !== 1006 || code >= 3e3 && code <= 4999;
    }
    function _isValidUTF8(buf) {
      const len = buf.length;
      let i2 = 0;
      while (i2 < len) {
        if ((buf[i2] & 128) === 0) {
          i2++;
        } else if ((buf[i2] & 224) === 192) {
          if (i2 + 1 === len || (buf[i2 + 1] & 192) !== 128 || (buf[i2] & 254) === 192) {
            return false;
          }
          i2 += 2;
        } else if ((buf[i2] & 240) === 224) {
          if (i2 + 2 >= len || (buf[i2 + 1] & 192) !== 128 || (buf[i2 + 2] & 192) !== 128 || buf[i2] === 224 && (buf[i2 + 1] & 224) === 128 || // Overlong
          buf[i2] === 237 && (buf[i2 + 1] & 224) === 160) {
            return false;
          }
          i2 += 3;
        } else if ((buf[i2] & 248) === 240) {
          if (i2 + 3 >= len || (buf[i2 + 1] & 192) !== 128 || (buf[i2 + 2] & 192) !== 128 || (buf[i2 + 3] & 192) !== 128 || buf[i2] === 240 && (buf[i2 + 1] & 240) === 128 || // Overlong
          buf[i2] === 244 && buf[i2 + 1] > 143 || buf[i2] > 244) {
            return false;
          }
          i2 += 4;
        } else {
          return false;
        }
      }
      return true;
    }
    function isBlob(value) {
      return hasBlob && typeof value === "object" && typeof value.arrayBuffer === "function" && typeof value.type === "string" && typeof value.stream === "function" && (value[Symbol.toStringTag] === "Blob" || value[Symbol.toStringTag] === "File");
    }
    module2.exports = {
      isBlob,
      isValidStatusCode,
      isValidUTF8: _isValidUTF8,
      tokenChars
    };
    if (isUtf8) {
      module2.exports.isValidUTF8 = function(buf) {
        return buf.length < 24 ? _isValidUTF8(buf) : isUtf8(buf);
      };
    } else if (!process.env.WS_NO_UTF_8_VALIDATE) {
      try {
        const isValidUTF8 = require("utf-8-validate");
        module2.exports.isValidUTF8 = function(buf) {
          return buf.length < 32 ? _isValidUTF8(buf) : isValidUTF8(buf);
        };
      } catch (e) {
      }
    }
  }
});

// node_modules/ws/lib/receiver.js
var require_receiver = __commonJS({
  "node_modules/ws/lib/receiver.js"(exports2, module2) {
    "use strict";
    var { Writable } = require("stream");
    var PerMessageDeflate2 = require_permessage_deflate();
    var {
      BINARY_TYPES,
      EMPTY_BUFFER,
      kStatusCode,
      kWebSocket
    } = require_constants();
    var { concat, toArrayBuffer, unmask } = require_buffer_util();
    var { isValidStatusCode, isValidUTF8 } = require_validation();
    var FastBuffer = Buffer[Symbol.species];
    var GET_INFO = 0;
    var GET_PAYLOAD_LENGTH_16 = 1;
    var GET_PAYLOAD_LENGTH_64 = 2;
    var GET_MASK = 3;
    var GET_DATA = 4;
    var INFLATING = 5;
    var DEFER_EVENT = 6;
    var Receiver2 = class extends Writable {
      /**
       * Creates a Receiver instance.
       *
       * @param {Object} [options] Options object
       * @param {Boolean} [options.allowSynchronousEvents=true] Specifies whether
       *     any of the `'message'`, `'ping'`, and `'pong'` events can be emitted
       *     multiple times in the same tick
       * @param {String} [options.binaryType=nodebuffer] The type for binary data
       * @param {Object} [options.extensions] An object containing the negotiated
       *     extensions
       * @param {Boolean} [options.isServer=false] Specifies whether to operate in
       *     client or server mode
       * @param {Number} [options.maxBufferedChunks=0] The maximum number of
       *     buffered data chunks
       * @param {Number} [options.maxFragments=0] The maximum number of message
       *     fragments
       * @param {Number} [options.maxPayload=0] The maximum allowed message length
       * @param {Boolean} [options.skipUTF8Validation=false] Specifies whether or
       *     not to skip UTF-8 validation for text and close messages
       */
      constructor(options2 = {}) {
        super();
        this._allowSynchronousEvents = options2.allowSynchronousEvents !== void 0 ? options2.allowSynchronousEvents : true;
        this._binaryType = options2.binaryType || BINARY_TYPES[0];
        this._extensions = options2.extensions || {};
        this._isServer = !!options2.isServer;
        this._maxBufferedChunks = options2.maxBufferedChunks | 0;
        this._maxFragments = options2.maxFragments | 0;
        this._maxPayload = options2.maxPayload | 0;
        this._skipUTF8Validation = !!options2.skipUTF8Validation;
        this[kWebSocket] = void 0;
        this._bufferedBytes = 0;
        this._buffers = [];
        this._compressed = false;
        this._payloadLength = 0;
        this._mask = void 0;
        this._fragmented = 0;
        this._masked = false;
        this._fin = false;
        this._opcode = 0;
        this._totalPayloadLength = 0;
        this._messageLength = 0;
        this._numFragments = 0;
        this._fragments = [];
        this._errored = false;
        this._loop = false;
        this._state = GET_INFO;
      }
      /**
       * Implements `Writable.prototype._write()`.
       *
       * @param {Buffer} chunk The chunk of data to write
       * @param {String} encoding The character encoding of `chunk`
       * @param {Function} cb Callback
       * @private
       */
      _write(chunk, encoding, cb) {
        if (this._opcode === 8 && this._state == GET_INFO) return cb();
        if (this._maxBufferedChunks > 0 && this._buffers.length >= this._maxBufferedChunks) {
          cb(
            this.createError(
              RangeError,
              "Too many buffered chunks",
              false,
              1008,
              "WS_ERR_TOO_MANY_BUFFERED_PARTS"
            )
          );
          return;
        }
        this._bufferedBytes += chunk.length;
        this._buffers.push(chunk);
        this.startLoop(cb);
      }
      /**
       * Consumes `n` bytes from the buffered data.
       *
       * @param {Number} n The number of bytes to consume
       * @return {Buffer} The consumed bytes
       * @private
       */
      consume(n) {
        this._bufferedBytes -= n;
        if (n === this._buffers[0].length) return this._buffers.shift();
        if (n < this._buffers[0].length) {
          const buf = this._buffers[0];
          this._buffers[0] = new FastBuffer(
            buf.buffer,
            buf.byteOffset + n,
            buf.length - n
          );
          return new FastBuffer(buf.buffer, buf.byteOffset, n);
        }
        const dst = Buffer.allocUnsafe(n);
        do {
          const buf = this._buffers[0];
          const offset = dst.length - n;
          if (n >= buf.length) {
            dst.set(this._buffers.shift(), offset);
          } else {
            dst.set(new Uint8Array(buf.buffer, buf.byteOffset, n), offset);
            this._buffers[0] = new FastBuffer(
              buf.buffer,
              buf.byteOffset + n,
              buf.length - n
            );
          }
          n -= buf.length;
        } while (n > 0);
        return dst;
      }
      /**
       * Starts the parsing loop.
       *
       * @param {Function} cb Callback
       * @private
       */
      startLoop(cb) {
        this._loop = true;
        do {
          switch (this._state) {
            case GET_INFO:
              this.getInfo(cb);
              break;
            case GET_PAYLOAD_LENGTH_16:
              this.getPayloadLength16(cb);
              break;
            case GET_PAYLOAD_LENGTH_64:
              this.getPayloadLength64(cb);
              break;
            case GET_MASK:
              this.getMask();
              break;
            case GET_DATA:
              this.getData(cb);
              break;
            case INFLATING:
            case DEFER_EVENT:
              this._loop = false;
              return;
          }
        } while (this._loop);
        if (!this._errored) cb();
      }
      /**
       * Reads the first two bytes of a frame.
       *
       * @param {Function} cb Callback
       * @private
       */
      getInfo(cb) {
        if (this._bufferedBytes < 2) {
          this._loop = false;
          return;
        }
        let buf = this._buffers[0];
        if (buf.length > 2) {
          this._bufferedBytes -= 2;
          this._buffers[0] = new FastBuffer(
            buf.buffer,
            buf.byteOffset + 2,
            buf.length - 2
          );
        } else {
          buf = this.consume(2);
        }
        if ((buf[0] & 48) !== 0) {
          const error = this.createError(
            RangeError,
            "RSV2 and RSV3 must be clear",
            true,
            1002,
            "WS_ERR_UNEXPECTED_RSV_2_3"
          );
          cb(error);
          return;
        }
        const compressed = (buf[0] & 64) === 64;
        if (compressed && !this._extensions[PerMessageDeflate2.extensionName]) {
          const error = this.createError(
            RangeError,
            "RSV1 must be clear",
            true,
            1002,
            "WS_ERR_UNEXPECTED_RSV_1"
          );
          cb(error);
          return;
        }
        this._fin = (buf[0] & 128) === 128;
        this._opcode = buf[0] & 15;
        this._payloadLength = buf[1] & 127;
        if (this._opcode === 0) {
          if (compressed) {
            const error = this.createError(
              RangeError,
              "RSV1 must be clear",
              true,
              1002,
              "WS_ERR_UNEXPECTED_RSV_1"
            );
            cb(error);
            return;
          }
          if (!this._fragmented) {
            const error = this.createError(
              RangeError,
              "invalid opcode 0",
              true,
              1002,
              "WS_ERR_INVALID_OPCODE"
            );
            cb(error);
            return;
          }
          this._opcode = this._fragmented;
        } else if (this._opcode === 1 || this._opcode === 2) {
          if (this._fragmented) {
            const error = this.createError(
              RangeError,
              `invalid opcode ${this._opcode}`,
              true,
              1002,
              "WS_ERR_INVALID_OPCODE"
            );
            cb(error);
            return;
          }
          this._compressed = compressed;
        } else if (this._opcode > 7 && this._opcode < 11) {
          if (!this._fin) {
            const error = this.createError(
              RangeError,
              "FIN must be set",
              true,
              1002,
              "WS_ERR_EXPECTED_FIN"
            );
            cb(error);
            return;
          }
          if (compressed) {
            const error = this.createError(
              RangeError,
              "RSV1 must be clear",
              true,
              1002,
              "WS_ERR_UNEXPECTED_RSV_1"
            );
            cb(error);
            return;
          }
          if (this._payloadLength > 125 || this._opcode === 8 && this._payloadLength === 1) {
            const error = this.createError(
              RangeError,
              `invalid payload length ${this._payloadLength}`,
              true,
              1002,
              "WS_ERR_INVALID_CONTROL_PAYLOAD_LENGTH"
            );
            cb(error);
            return;
          }
        } else {
          const error = this.createError(
            RangeError,
            `invalid opcode ${this._opcode}`,
            true,
            1002,
            "WS_ERR_INVALID_OPCODE"
          );
          cb(error);
          return;
        }
        if (!this._fin && !this._fragmented) this._fragmented = this._opcode;
        this._masked = (buf[1] & 128) === 128;
        if (this._isServer) {
          if (!this._masked) {
            const error = this.createError(
              RangeError,
              "MASK must be set",
              true,
              1002,
              "WS_ERR_EXPECTED_MASK"
            );
            cb(error);
            return;
          }
        } else if (this._masked) {
          const error = this.createError(
            RangeError,
            "MASK must be clear",
            true,
            1002,
            "WS_ERR_UNEXPECTED_MASK"
          );
          cb(error);
          return;
        }
        if (this._payloadLength === 126) this._state = GET_PAYLOAD_LENGTH_16;
        else if (this._payloadLength === 127) this._state = GET_PAYLOAD_LENGTH_64;
        else this.haveLength(cb);
      }
      /**
       * Gets extended payload length (7+16).
       *
       * @param {Function} cb Callback
       * @private
       */
      getPayloadLength16(cb) {
        if (this._bufferedBytes < 2) {
          this._loop = false;
          return;
        }
        this._payloadLength = this.consume(2).readUInt16BE(0);
        this.haveLength(cb);
      }
      /**
       * Gets extended payload length (7+64).
       *
       * @param {Function} cb Callback
       * @private
       */
      getPayloadLength64(cb) {
        if (this._bufferedBytes < 8) {
          this._loop = false;
          return;
        }
        const buf = this.consume(8);
        const num = buf.readUInt32BE(0);
        if (num > Math.pow(2, 53 - 32) - 1) {
          const error = this.createError(
            RangeError,
            "Unsupported WebSocket frame: payload length > 2^53 - 1",
            false,
            1009,
            "WS_ERR_UNSUPPORTED_DATA_PAYLOAD_LENGTH"
          );
          cb(error);
          return;
        }
        this._payloadLength = num * Math.pow(2, 32) + buf.readUInt32BE(4);
        this.haveLength(cb);
      }
      /**
       * Payload length has been read.
       *
       * @param {Function} cb Callback
       * @private
       */
      haveLength(cb) {
        if (this._payloadLength && this._opcode < 8) {
          this._totalPayloadLength += this._payloadLength;
          if (this._totalPayloadLength > this._maxPayload && this._maxPayload > 0) {
            const error = this.createError(
              RangeError,
              "Max payload size exceeded",
              false,
              1009,
              "WS_ERR_UNSUPPORTED_MESSAGE_LENGTH"
            );
            cb(error);
            return;
          }
        }
        if (this._masked) this._state = GET_MASK;
        else this._state = GET_DATA;
      }
      /**
       * Reads mask bytes.
       *
       * @private
       */
      getMask() {
        if (this._bufferedBytes < 4) {
          this._loop = false;
          return;
        }
        this._mask = this.consume(4);
        this._state = GET_DATA;
      }
      /**
       * Reads data bytes.
       *
       * @param {Function} cb Callback
       * @private
       */
      getData(cb) {
        let data2 = EMPTY_BUFFER;
        if (this._payloadLength) {
          if (this._bufferedBytes < this._payloadLength) {
            this._loop = false;
            return;
          }
          data2 = this.consume(this._payloadLength);
          if (this._masked && (this._mask[0] | this._mask[1] | this._mask[2] | this._mask[3]) !== 0) {
            unmask(data2, this._mask);
          }
        }
        this._mask = void 0;
        if (this._opcode > 7) {
          this.controlMessage(data2, cb);
          return;
        }
        if (this._maxFragments > 0 && ++this._numFragments > this._maxFragments) {
          const error = this.createError(
            RangeError,
            "Too many message fragments",
            false,
            1008,
            "WS_ERR_TOO_MANY_BUFFERED_PARTS"
          );
          cb(error);
          return;
        }
        if (this._compressed) {
          this._state = INFLATING;
          this.decompress(data2, cb);
          return;
        }
        if (data2.length) {
          this._messageLength = this._totalPayloadLength;
          this._fragments.push(data2);
        }
        this.dataMessage(cb);
      }
      /**
       * Decompresses data.
       *
       * @param {Buffer} data Compressed data
       * @param {Function} cb Callback
       * @private
       */
      decompress(data2, cb) {
        const perMessageDeflate = this._extensions[PerMessageDeflate2.extensionName];
        perMessageDeflate.decompress(data2, this._fin, (err2, buf) => {
          if (err2) return cb(err2);
          if (buf.length) {
            this._messageLength += buf.length;
            if (this._messageLength > this._maxPayload && this._maxPayload > 0) {
              const error = this.createError(
                RangeError,
                "Max payload size exceeded",
                false,
                1009,
                "WS_ERR_UNSUPPORTED_MESSAGE_LENGTH"
              );
              cb(error);
              return;
            }
            this._fragments.push(buf);
          }
          this.dataMessage(cb);
          if (this._state === GET_INFO) this.startLoop(cb);
        });
      }
      /**
       * Handles a data message.
       *
       * @param {Function} cb Callback
       * @private
       */
      dataMessage(cb) {
        if (!this._fin) {
          this._state = GET_INFO;
          return;
        }
        const messageLength = this._messageLength;
        const fragments = this._fragments;
        this._totalPayloadLength = 0;
        this._messageLength = 0;
        this._fragmented = 0;
        this._numFragments = 0;
        this._fragments = [];
        if (this._opcode === 2) {
          let data2;
          if (this._binaryType === "nodebuffer") {
            data2 = concat(fragments, messageLength);
          } else if (this._binaryType === "arraybuffer") {
            data2 = toArrayBuffer(concat(fragments, messageLength));
          } else if (this._binaryType === "blob") {
            data2 = new Blob(fragments);
          } else {
            data2 = fragments;
          }
          if (this._allowSynchronousEvents) {
            this.emit("message", data2, true);
            this._state = GET_INFO;
          } else {
            this._state = DEFER_EVENT;
            setImmediate(() => {
              this.emit("message", data2, true);
              this._state = GET_INFO;
              this.startLoop(cb);
            });
          }
        } else {
          const buf = concat(fragments, messageLength);
          if (!this._skipUTF8Validation && !isValidUTF8(buf)) {
            const error = this.createError(
              Error,
              "invalid UTF-8 sequence",
              true,
              1007,
              "WS_ERR_INVALID_UTF8"
            );
            cb(error);
            return;
          }
          if (this._state === INFLATING || this._allowSynchronousEvents) {
            this.emit("message", buf, false);
            this._state = GET_INFO;
          } else {
            this._state = DEFER_EVENT;
            setImmediate(() => {
              this.emit("message", buf, false);
              this._state = GET_INFO;
              this.startLoop(cb);
            });
          }
        }
      }
      /**
       * Handles a control message.
       *
       * @param {Buffer} data Data to handle
       * @return {(Error|RangeError|undefined)} A possible error
       * @private
       */
      controlMessage(data2, cb) {
        if (this._opcode === 8) {
          if (data2.length === 0) {
            this._loop = false;
            this.emit("conclude", 1005, EMPTY_BUFFER);
            this.end();
          } else {
            const code = data2.readUInt16BE(0);
            if (!isValidStatusCode(code)) {
              const error = this.createError(
                RangeError,
                `invalid status code ${code}`,
                true,
                1002,
                "WS_ERR_INVALID_CLOSE_CODE"
              );
              cb(error);
              return;
            }
            const buf = new FastBuffer(
              data2.buffer,
              data2.byteOffset + 2,
              data2.length - 2
            );
            if (!this._skipUTF8Validation && !isValidUTF8(buf)) {
              const error = this.createError(
                Error,
                "invalid UTF-8 sequence",
                true,
                1007,
                "WS_ERR_INVALID_UTF8"
              );
              cb(error);
              return;
            }
            this._loop = false;
            this.emit("conclude", code, buf);
            this.end();
          }
          this._state = GET_INFO;
          return;
        }
        if (this._allowSynchronousEvents) {
          this.emit(this._opcode === 9 ? "ping" : "pong", data2);
          this._state = GET_INFO;
        } else {
          this._state = DEFER_EVENT;
          setImmediate(() => {
            this.emit(this._opcode === 9 ? "ping" : "pong", data2);
            this._state = GET_INFO;
            this.startLoop(cb);
          });
        }
      }
      /**
       * Builds an error object.
       *
       * @param {function(new:Error|RangeError)} ErrorCtor The error constructor
       * @param {String} message The error message
       * @param {Boolean} prefix Specifies whether or not to add a default prefix to
       *     `message`
       * @param {Number} statusCode The status code
       * @param {String} errorCode The exposed error code
       * @return {(Error|RangeError)} The error
       * @private
       */
      createError(ErrorCtor, message, prefix, statusCode, errorCode) {
        this._loop = false;
        this._errored = true;
        const err2 = new ErrorCtor(
          prefix ? `Invalid WebSocket frame: ${message}` : message
        );
        Error.captureStackTrace(err2, this.createError);
        err2.code = errorCode;
        err2[kStatusCode] = statusCode;
        return err2;
      }
    };
    module2.exports = Receiver2;
  }
});

// node_modules/ws/lib/sender.js
var require_sender = __commonJS({
  "node_modules/ws/lib/sender.js"(exports2, module2) {
    "use strict";
    var { Duplex } = require("stream");
    var { randomFillSync } = require("crypto");
    var {
      types: { isUint8Array }
    } = require("util");
    var PerMessageDeflate2 = require_permessage_deflate();
    var { EMPTY_BUFFER, kWebSocket, NOOP } = require_constants();
    var { isBlob, isValidStatusCode } = require_validation();
    var { mask: applyMask, toBuffer } = require_buffer_util();
    var kByteLength = /* @__PURE__ */ Symbol("kByteLength");
    var maskBuffer = Buffer.alloc(4);
    var RANDOM_POOL_SIZE = 8 * 1024;
    var randomPool;
    var randomPoolPointer = RANDOM_POOL_SIZE;
    var DEFAULT = 0;
    var DEFLATING = 1;
    var GET_BLOB_DATA = 2;
    var Sender2 = class _Sender {
      /**
       * Creates a Sender instance.
       *
       * @param {Duplex} socket The connection socket
       * @param {Object} [extensions] An object containing the negotiated extensions
       * @param {Function} [generateMask] The function used to generate the masking
       *     key
       */
      constructor(socket, extensions, generateMask) {
        this._extensions = extensions || {};
        if (generateMask) {
          this._generateMask = generateMask;
          this._maskBuffer = Buffer.alloc(4);
        }
        this._socket = socket;
        this._firstFragment = true;
        this._compress = false;
        this._bufferedBytes = 0;
        this._queue = [];
        this._state = DEFAULT;
        this.onerror = NOOP;
        this[kWebSocket] = void 0;
      }
      /**
       * Frames a piece of data according to the HyBi WebSocket protocol.
       *
       * @param {(Buffer|String)} data The data to frame
       * @param {Object} options Options object
       * @param {Boolean} [options.fin=false] Specifies whether or not to set the
       *     FIN bit
       * @param {Function} [options.generateMask] The function used to generate the
       *     masking key
       * @param {Boolean} [options.mask=false] Specifies whether or not to mask
       *     `data`
       * @param {Buffer} [options.maskBuffer] The buffer used to store the masking
       *     key
       * @param {Number} options.opcode The opcode
       * @param {Boolean} [options.readOnly=false] Specifies whether `data` can be
       *     modified
       * @param {Boolean} [options.rsv1=false] Specifies whether or not to set the
       *     RSV1 bit
       * @return {(Buffer|String)[]} The framed data
       * @public
       */
      static frame(data2, options2) {
        let mask;
        let merge = false;
        let offset = 2;
        let skipMasking = false;
        if (options2.mask) {
          mask = options2.maskBuffer || maskBuffer;
          if (options2.generateMask) {
            options2.generateMask(mask);
          } else {
            if (randomPoolPointer === RANDOM_POOL_SIZE) {
              if (randomPool === void 0) {
                randomPool = Buffer.alloc(RANDOM_POOL_SIZE);
              }
              randomFillSync(randomPool, 0, RANDOM_POOL_SIZE);
              randomPoolPointer = 0;
            }
            mask[0] = randomPool[randomPoolPointer++];
            mask[1] = randomPool[randomPoolPointer++];
            mask[2] = randomPool[randomPoolPointer++];
            mask[3] = randomPool[randomPoolPointer++];
          }
          skipMasking = (mask[0] | mask[1] | mask[2] | mask[3]) === 0;
          offset = 6;
        }
        let dataLength;
        if (typeof data2 === "string") {
          if ((!options2.mask || skipMasking) && options2[kByteLength] !== void 0) {
            dataLength = options2[kByteLength];
          } else {
            data2 = Buffer.from(data2);
            dataLength = data2.length;
          }
        } else {
          dataLength = data2.length;
          merge = options2.mask && options2.readOnly && !skipMasking;
        }
        let payloadLength = dataLength;
        if (dataLength >= 65536) {
          offset += 8;
          payloadLength = 127;
        } else if (dataLength > 125) {
          offset += 2;
          payloadLength = 126;
        }
        const target = Buffer.allocUnsafe(merge ? dataLength + offset : offset);
        target[0] = options2.fin ? options2.opcode | 128 : options2.opcode;
        if (options2.rsv1) target[0] |= 64;
        target[1] = payloadLength;
        if (payloadLength === 126) {
          target.writeUInt16BE(dataLength, 2);
        } else if (payloadLength === 127) {
          target[2] = target[3] = 0;
          target.writeUIntBE(dataLength, 4, 6);
        }
        if (!options2.mask) {
          return dataLength ? [target, data2] : [target];
        }
        target[1] |= 128;
        target[offset - 4] = mask[0];
        target[offset - 3] = mask[1];
        target[offset - 2] = mask[2];
        target[offset - 1] = mask[3];
        if (!dataLength) return [target];
        if (skipMasking) return [target, data2];
        if (merge) {
          applyMask(data2, mask, target, offset, dataLength);
          return [target];
        }
        applyMask(data2, mask, data2, 0, dataLength);
        return [target, data2];
      }
      /**
       * Sends a close message to the other peer.
       *
       * @param {Number} [code] The status code component of the body
       * @param {(String|Buffer)} [data] The message component of the body
       * @param {Boolean} [mask=false] Specifies whether or not to mask the message
       * @param {Function} [cb] Callback
       * @public
       */
      close(code, data2, mask, cb) {
        let buf;
        if (code === void 0) {
          buf = EMPTY_BUFFER;
        } else if (typeof code !== "number" || !isValidStatusCode(code)) {
          throw new TypeError("First argument must be a valid error code number");
        } else if (data2 === void 0 || !data2.length) {
          buf = Buffer.allocUnsafe(2);
          buf.writeUInt16BE(code, 0);
        } else {
          const length = Buffer.byteLength(data2);
          if (length > 123) {
            throw new RangeError("The message must not be greater than 123 bytes");
          }
          buf = Buffer.allocUnsafe(2 + length);
          buf.writeUInt16BE(code, 0);
          if (typeof data2 === "string") {
            buf.write(data2, 2);
          } else if (isUint8Array(data2)) {
            buf.set(data2, 2);
          } else {
            throw new TypeError("Second argument must be a string or a Uint8Array");
          }
        }
        const options2 = {
          [kByteLength]: buf.length,
          fin: true,
          generateMask: this._generateMask,
          mask,
          maskBuffer: this._maskBuffer,
          opcode: 8,
          readOnly: false,
          rsv1: false
        };
        if (this._state !== DEFAULT) {
          this.enqueue([this.dispatch, buf, false, options2, cb]);
        } else {
          this.sendFrame(_Sender.frame(buf, options2), cb);
        }
      }
      /**
       * Sends a ping message to the other peer.
       *
       * @param {*} data The message to send
       * @param {Boolean} [mask=false] Specifies whether or not to mask `data`
       * @param {Function} [cb] Callback
       * @public
       */
      ping(data2, mask, cb) {
        let byteLength;
        let readOnly;
        if (typeof data2 === "string") {
          byteLength = Buffer.byteLength(data2);
          readOnly = false;
        } else if (isBlob(data2)) {
          byteLength = data2.size;
          readOnly = false;
        } else {
          data2 = toBuffer(data2);
          byteLength = data2.length;
          readOnly = toBuffer.readOnly;
        }
        if (byteLength > 125) {
          throw new RangeError("The data size must not be greater than 125 bytes");
        }
        const options2 = {
          [kByteLength]: byteLength,
          fin: true,
          generateMask: this._generateMask,
          mask,
          maskBuffer: this._maskBuffer,
          opcode: 9,
          readOnly,
          rsv1: false
        };
        if (isBlob(data2)) {
          if (this._state !== DEFAULT) {
            this.enqueue([this.getBlobData, data2, false, options2, cb]);
          } else {
            this.getBlobData(data2, false, options2, cb);
          }
        } else if (this._state !== DEFAULT) {
          this.enqueue([this.dispatch, data2, false, options2, cb]);
        } else {
          this.sendFrame(_Sender.frame(data2, options2), cb);
        }
      }
      /**
       * Sends a pong message to the other peer.
       *
       * @param {*} data The message to send
       * @param {Boolean} [mask=false] Specifies whether or not to mask `data`
       * @param {Function} [cb] Callback
       * @public
       */
      pong(data2, mask, cb) {
        let byteLength;
        let readOnly;
        if (typeof data2 === "string") {
          byteLength = Buffer.byteLength(data2);
          readOnly = false;
        } else if (isBlob(data2)) {
          byteLength = data2.size;
          readOnly = false;
        } else {
          data2 = toBuffer(data2);
          byteLength = data2.length;
          readOnly = toBuffer.readOnly;
        }
        if (byteLength > 125) {
          throw new RangeError("The data size must not be greater than 125 bytes");
        }
        const options2 = {
          [kByteLength]: byteLength,
          fin: true,
          generateMask: this._generateMask,
          mask,
          maskBuffer: this._maskBuffer,
          opcode: 10,
          readOnly,
          rsv1: false
        };
        if (isBlob(data2)) {
          if (this._state !== DEFAULT) {
            this.enqueue([this.getBlobData, data2, false, options2, cb]);
          } else {
            this.getBlobData(data2, false, options2, cb);
          }
        } else if (this._state !== DEFAULT) {
          this.enqueue([this.dispatch, data2, false, options2, cb]);
        } else {
          this.sendFrame(_Sender.frame(data2, options2), cb);
        }
      }
      /**
       * Sends a data message to the other peer.
       *
       * @param {*} data The message to send
       * @param {Object} options Options object
       * @param {Boolean} [options.binary=false] Specifies whether `data` is binary
       *     or text
       * @param {Boolean} [options.compress=false] Specifies whether or not to
       *     compress `data`
       * @param {Boolean} [options.fin=false] Specifies whether the fragment is the
       *     last one
       * @param {Boolean} [options.mask=false] Specifies whether or not to mask
       *     `data`
       * @param {Function} [cb] Callback
       * @public
       */
      send(data2, options2, cb) {
        const perMessageDeflate = this._extensions[PerMessageDeflate2.extensionName];
        let opcode = options2.binary ? 2 : 1;
        let rsv1 = options2.compress;
        let byteLength;
        let readOnly;
        if (typeof data2 === "string") {
          byteLength = Buffer.byteLength(data2);
          readOnly = false;
        } else if (isBlob(data2)) {
          byteLength = data2.size;
          readOnly = false;
        } else {
          data2 = toBuffer(data2);
          byteLength = data2.length;
          readOnly = toBuffer.readOnly;
        }
        if (this._firstFragment) {
          this._firstFragment = false;
          if (rsv1 && perMessageDeflate && perMessageDeflate.params[perMessageDeflate._isServer ? "server_no_context_takeover" : "client_no_context_takeover"]) {
            rsv1 = byteLength >= perMessageDeflate._threshold;
          }
          this._compress = rsv1;
        } else {
          rsv1 = false;
          opcode = 0;
        }
        if (options2.fin) this._firstFragment = true;
        const opts = {
          [kByteLength]: byteLength,
          fin: options2.fin,
          generateMask: this._generateMask,
          mask: options2.mask,
          maskBuffer: this._maskBuffer,
          opcode,
          readOnly,
          rsv1
        };
        if (isBlob(data2)) {
          if (this._state !== DEFAULT) {
            this.enqueue([this.getBlobData, data2, this._compress, opts, cb]);
          } else {
            this.getBlobData(data2, this._compress, opts, cb);
          }
        } else if (this._state !== DEFAULT) {
          this.enqueue([this.dispatch, data2, this._compress, opts, cb]);
        } else {
          this.dispatch(data2, this._compress, opts, cb);
        }
      }
      /**
       * Gets the contents of a blob as binary data.
       *
       * @param {Blob} blob The blob
       * @param {Boolean} [compress=false] Specifies whether or not to compress
       *     the data
       * @param {Object} options Options object
       * @param {Boolean} [options.fin=false] Specifies whether or not to set the
       *     FIN bit
       * @param {Function} [options.generateMask] The function used to generate the
       *     masking key
       * @param {Boolean} [options.mask=false] Specifies whether or not to mask
       *     `data`
       * @param {Buffer} [options.maskBuffer] The buffer used to store the masking
       *     key
       * @param {Number} options.opcode The opcode
       * @param {Boolean} [options.readOnly=false] Specifies whether `data` can be
       *     modified
       * @param {Boolean} [options.rsv1=false] Specifies whether or not to set the
       *     RSV1 bit
       * @param {Function} [cb] Callback
       * @private
       */
      getBlobData(blob, compress, options2, cb) {
        this._bufferedBytes += options2[kByteLength];
        this._state = GET_BLOB_DATA;
        blob.arrayBuffer().then((arrayBuffer) => {
          if (this._socket.destroyed) {
            const err2 = new Error(
              "The socket was closed while the blob was being read"
            );
            process.nextTick(callCallbacks, this, err2, cb);
            return;
          }
          this._bufferedBytes -= options2[kByteLength];
          const data2 = toBuffer(arrayBuffer);
          if (!compress) {
            this._state = DEFAULT;
            this.sendFrame(_Sender.frame(data2, options2), cb);
            this.dequeue();
          } else {
            this.dispatch(data2, compress, options2, cb);
          }
        }).catch((err2) => {
          process.nextTick(onError, this, err2, cb);
        });
      }
      /**
       * Dispatches a message.
       *
       * @param {(Buffer|String)} data The message to send
       * @param {Boolean} [compress=false] Specifies whether or not to compress
       *     `data`
       * @param {Object} options Options object
       * @param {Boolean} [options.fin=false] Specifies whether or not to set the
       *     FIN bit
       * @param {Function} [options.generateMask] The function used to generate the
       *     masking key
       * @param {Boolean} [options.mask=false] Specifies whether or not to mask
       *     `data`
       * @param {Buffer} [options.maskBuffer] The buffer used to store the masking
       *     key
       * @param {Number} options.opcode The opcode
       * @param {Boolean} [options.readOnly=false] Specifies whether `data` can be
       *     modified
       * @param {Boolean} [options.rsv1=false] Specifies whether or not to set the
       *     RSV1 bit
       * @param {Function} [cb] Callback
       * @private
       */
      dispatch(data2, compress, options2, cb) {
        if (!compress) {
          this.sendFrame(_Sender.frame(data2, options2), cb);
          return;
        }
        const perMessageDeflate = this._extensions[PerMessageDeflate2.extensionName];
        this._bufferedBytes += options2[kByteLength];
        this._state = DEFLATING;
        perMessageDeflate.compress(data2, options2.fin, (_, buf) => {
          if (this._socket.destroyed) {
            const err2 = new Error(
              "The socket was closed while data was being compressed"
            );
            callCallbacks(this, err2, cb);
            return;
          }
          this._bufferedBytes -= options2[kByteLength];
          this._state = DEFAULT;
          options2.readOnly = false;
          this.sendFrame(_Sender.frame(buf, options2), cb);
          this.dequeue();
        });
      }
      /**
       * Executes queued send operations.
       *
       * @private
       */
      dequeue() {
        while (this._state === DEFAULT && this._queue.length) {
          const params = this._queue.shift();
          this._bufferedBytes -= params[3][kByteLength];
          Reflect.apply(params[0], this, params.slice(1));
        }
      }
      /**
       * Enqueues a send operation.
       *
       * @param {Array} params Send operation parameters.
       * @private
       */
      enqueue(params) {
        this._bufferedBytes += params[3][kByteLength];
        this._queue.push(params);
      }
      /**
       * Sends a frame.
       *
       * @param {(Buffer | String)[]} list The frame to send
       * @param {Function} [cb] Callback
       * @private
       */
      sendFrame(list, cb) {
        if (list.length === 2) {
          this._socket.cork();
          this._socket.write(list[0]);
          this._socket.write(list[1], cb);
          this._socket.uncork();
        } else {
          this._socket.write(list[0], cb);
        }
      }
    };
    module2.exports = Sender2;
    function callCallbacks(sender, err2, cb) {
      if (typeof cb === "function") cb(err2);
      for (let i2 = 0; i2 < sender._queue.length; i2++) {
        const params = sender._queue[i2];
        const callback = params[params.length - 1];
        if (typeof callback === "function") callback(err2);
      }
    }
    function onError(sender, err2, cb) {
      callCallbacks(sender, err2, cb);
      sender.onerror(err2);
    }
  }
});

// node_modules/ws/lib/event-target.js
var require_event_target = __commonJS({
  "node_modules/ws/lib/event-target.js"(exports2, module2) {
    "use strict";
    var { kForOnEventAttribute, kListener } = require_constants();
    var kCode = /* @__PURE__ */ Symbol("kCode");
    var kData = /* @__PURE__ */ Symbol("kData");
    var kError = /* @__PURE__ */ Symbol("kError");
    var kMessage = /* @__PURE__ */ Symbol("kMessage");
    var kReason = /* @__PURE__ */ Symbol("kReason");
    var kTarget = /* @__PURE__ */ Symbol("kTarget");
    var kType = /* @__PURE__ */ Symbol("kType");
    var kWasClean = /* @__PURE__ */ Symbol("kWasClean");
    var Event = class {
      /**
       * Create a new `Event`.
       *
       * @param {String} type The name of the event
       * @throws {TypeError} If the `type` argument is not specified
       */
      constructor(type) {
        this[kTarget] = null;
        this[kType] = type;
      }
      /**
       * @type {*}
       */
      get target() {
        return this[kTarget];
      }
      /**
       * @type {String}
       */
      get type() {
        return this[kType];
      }
    };
    Object.defineProperty(Event.prototype, "target", { enumerable: true });
    Object.defineProperty(Event.prototype, "type", { enumerable: true });
    var CloseEvent = class extends Event {
      /**
       * Create a new `CloseEvent`.
       *
       * @param {String} type The name of the event
       * @param {Object} [options] A dictionary object that allows for setting
       *     attributes via object members of the same name
       * @param {Number} [options.code=0] The status code explaining why the
       *     connection was closed
       * @param {String} [options.reason=''] A human-readable string explaining why
       *     the connection was closed
       * @param {Boolean} [options.wasClean=false] Indicates whether or not the
       *     connection was cleanly closed
       */
      constructor(type, options2 = {}) {
        super(type);
        this[kCode] = options2.code === void 0 ? 0 : options2.code;
        this[kReason] = options2.reason === void 0 ? "" : options2.reason;
        this[kWasClean] = options2.wasClean === void 0 ? false : options2.wasClean;
      }
      /**
       * @type {Number}
       */
      get code() {
        return this[kCode];
      }
      /**
       * @type {String}
       */
      get reason() {
        return this[kReason];
      }
      /**
       * @type {Boolean}
       */
      get wasClean() {
        return this[kWasClean];
      }
    };
    Object.defineProperty(CloseEvent.prototype, "code", { enumerable: true });
    Object.defineProperty(CloseEvent.prototype, "reason", { enumerable: true });
    Object.defineProperty(CloseEvent.prototype, "wasClean", { enumerable: true });
    var ErrorEvent = class extends Event {
      /**
       * Create a new `ErrorEvent`.
       *
       * @param {String} type The name of the event
       * @param {Object} [options] A dictionary object that allows for setting
       *     attributes via object members of the same name
       * @param {*} [options.error=null] The error that generated this event
       * @param {String} [options.message=''] The error message
       */
      constructor(type, options2 = {}) {
        super(type);
        this[kError] = options2.error === void 0 ? null : options2.error;
        this[kMessage] = options2.message === void 0 ? "" : options2.message;
      }
      /**
       * @type {*}
       */
      get error() {
        return this[kError];
      }
      /**
       * @type {String}
       */
      get message() {
        return this[kMessage];
      }
    };
    Object.defineProperty(ErrorEvent.prototype, "error", { enumerable: true });
    Object.defineProperty(ErrorEvent.prototype, "message", { enumerable: true });
    var MessageEvent = class extends Event {
      /**
       * Create a new `MessageEvent`.
       *
       * @param {String} type The name of the event
       * @param {Object} [options] A dictionary object that allows for setting
       *     attributes via object members of the same name
       * @param {*} [options.data=null] The message content
       */
      constructor(type, options2 = {}) {
        super(type);
        this[kData] = options2.data === void 0 ? null : options2.data;
      }
      /**
       * @type {*}
       */
      get data() {
        return this[kData];
      }
    };
    Object.defineProperty(MessageEvent.prototype, "data", { enumerable: true });
    var EventTarget = {
      /**
       * Register an event listener.
       *
       * @param {String} type A string representing the event type to listen for
       * @param {(Function|Object)} handler The listener to add
       * @param {Object} [options] An options object specifies characteristics about
       *     the event listener
       * @param {Boolean} [options.once=false] A `Boolean` indicating that the
       *     listener should be invoked at most once after being added. If `true`,
       *     the listener would be automatically removed when invoked.
       * @public
       */
      addEventListener(type, handler, options2 = {}) {
        for (const listener of this.listeners(type)) {
          if (!options2[kForOnEventAttribute] && listener[kListener] === handler && !listener[kForOnEventAttribute]) {
            return;
          }
        }
        let wrapper;
        if (type === "message") {
          wrapper = function onMessage2(data2, isBinary) {
            const event = new MessageEvent("message", {
              data: isBinary ? data2 : data2.toString()
            });
            event[kTarget] = this;
            callListener(handler, this, event);
          };
        } else if (type === "close") {
          wrapper = function onClose(code, message) {
            const event = new CloseEvent("close", {
              code,
              reason: message.toString(),
              wasClean: this._closeFrameReceived && this._closeFrameSent
            });
            event[kTarget] = this;
            callListener(handler, this, event);
          };
        } else if (type === "error") {
          wrapper = function onError(error) {
            const event = new ErrorEvent("error", {
              error,
              message: error.message
            });
            event[kTarget] = this;
            callListener(handler, this, event);
          };
        } else if (type === "open") {
          wrapper = function onOpen() {
            const event = new Event("open");
            event[kTarget] = this;
            callListener(handler, this, event);
          };
        } else {
          return;
        }
        wrapper[kForOnEventAttribute] = !!options2[kForOnEventAttribute];
        wrapper[kListener] = handler;
        if (options2.once) {
          this.once(type, wrapper);
        } else {
          this.on(type, wrapper);
        }
      },
      /**
       * Remove an event listener.
       *
       * @param {String} type A string representing the event type to remove
       * @param {(Function|Object)} handler The listener to remove
       * @public
       */
      removeEventListener(type, handler) {
        for (const listener of this.listeners(type)) {
          if (listener[kListener] === handler && !listener[kForOnEventAttribute]) {
            this.removeListener(type, listener);
            break;
          }
        }
      }
    };
    module2.exports = {
      CloseEvent,
      ErrorEvent,
      Event,
      EventTarget,
      MessageEvent
    };
    function callListener(listener, thisArg, event) {
      if (typeof listener === "object" && listener.handleEvent) {
        listener.handleEvent.call(listener, event);
      } else {
        listener.call(thisArg, event);
      }
    }
  }
});

// node_modules/ws/lib/extension.js
var require_extension = __commonJS({
  "node_modules/ws/lib/extension.js"(exports2, module2) {
    "use strict";
    var { tokenChars } = require_validation();
    function push(dest, name, elem) {
      if (dest[name] === void 0) dest[name] = [elem];
      else dest[name].push(elem);
    }
    function parse(header) {
      const offers = /* @__PURE__ */ Object.create(null);
      let params = /* @__PURE__ */ Object.create(null);
      let mustUnescape = false;
      let isEscaping = false;
      let inQuotes = false;
      let extensionName;
      let paramName;
      let start = -1;
      let code = -1;
      let end = -1;
      let i2 = 0;
      for (; i2 < header.length; i2++) {
        code = header.charCodeAt(i2);
        if (extensionName === void 0) {
          if (end === -1 && tokenChars[code] === 1) {
            if (start === -1) start = i2;
          } else if (i2 !== 0 && (code === 32 || code === 9)) {
            if (end === -1 && start !== -1) end = i2;
          } else if (code === 59 || code === 44) {
            if (start === -1) {
              throw new SyntaxError(`Unexpected character at index ${i2}`);
            }
            if (end === -1) end = i2;
            const name = header.slice(start, end);
            if (code === 44) {
              push(offers, name, params);
              params = /* @__PURE__ */ Object.create(null);
            } else {
              extensionName = name;
            }
            start = end = -1;
          } else {
            throw new SyntaxError(`Unexpected character at index ${i2}`);
          }
        } else if (paramName === void 0) {
          if (end === -1 && tokenChars[code] === 1) {
            if (start === -1) start = i2;
          } else if (code === 32 || code === 9) {
            if (end === -1 && start !== -1) end = i2;
          } else if (code === 59 || code === 44) {
            if (start === -1) {
              throw new SyntaxError(`Unexpected character at index ${i2}`);
            }
            if (end === -1) end = i2;
            push(params, header.slice(start, end), true);
            if (code === 44) {
              push(offers, extensionName, params);
              params = /* @__PURE__ */ Object.create(null);
              extensionName = void 0;
            }
            start = end = -1;
          } else if (code === 61 && start !== -1 && end === -1) {
            paramName = header.slice(start, i2);
            start = end = -1;
          } else {
            throw new SyntaxError(`Unexpected character at index ${i2}`);
          }
        } else {
          if (isEscaping) {
            if (tokenChars[code] !== 1) {
              throw new SyntaxError(`Unexpected character at index ${i2}`);
            }
            if (start === -1) start = i2;
            else if (!mustUnescape) mustUnescape = true;
            isEscaping = false;
          } else if (inQuotes) {
            if (tokenChars[code] === 1) {
              if (start === -1) start = i2;
            } else if (code === 34 && start !== -1) {
              inQuotes = false;
              end = i2;
            } else if (code === 92) {
              isEscaping = true;
            } else {
              throw new SyntaxError(`Unexpected character at index ${i2}`);
            }
          } else if (code === 34 && header.charCodeAt(i2 - 1) === 61) {
            inQuotes = true;
          } else if (end === -1 && tokenChars[code] === 1) {
            if (start === -1) start = i2;
          } else if (start !== -1 && (code === 32 || code === 9)) {
            if (end === -1) end = i2;
          } else if (code === 59 || code === 44) {
            if (start === -1) {
              throw new SyntaxError(`Unexpected character at index ${i2}`);
            }
            if (end === -1) end = i2;
            let value = header.slice(start, end);
            if (mustUnescape) {
              value = value.replace(/\\/g, "");
              mustUnescape = false;
            }
            push(params, paramName, value);
            if (code === 44) {
              push(offers, extensionName, params);
              params = /* @__PURE__ */ Object.create(null);
              extensionName = void 0;
            }
            paramName = void 0;
            start = end = -1;
          } else {
            throw new SyntaxError(`Unexpected character at index ${i2}`);
          }
        }
      }
      if (start === -1 || inQuotes || code === 32 || code === 9) {
        throw new SyntaxError("Unexpected end of input");
      }
      if (end === -1) end = i2;
      const token = header.slice(start, end);
      if (extensionName === void 0) {
        push(offers, token, params);
      } else {
        if (paramName === void 0) {
          push(params, token, true);
        } else if (mustUnescape) {
          push(params, paramName, token.replace(/\\/g, ""));
        } else {
          push(params, paramName, token);
        }
        push(offers, extensionName, params);
      }
      return offers;
    }
    function format(extensions) {
      return Object.keys(extensions).map((extension2) => {
        let configurations = extensions[extension2];
        if (!Array.isArray(configurations)) configurations = [configurations];
        return configurations.map((params) => {
          return [extension2].concat(
            Object.keys(params).map((k) => {
              let values = params[k];
              if (!Array.isArray(values)) values = [values];
              return values.map((v) => v === true ? k : `${k}=${v}`).join("; ");
            })
          ).join("; ");
        }).join(", ");
      }).join(", ");
    }
    module2.exports = { format, parse };
  }
});

// node_modules/ws/lib/websocket.js
var require_websocket = __commonJS({
  "node_modules/ws/lib/websocket.js"(exports2, module2) {
    "use strict";
    var EventEmitter = require("events");
    var https = require("https");
    var http2 = require("http");
    var net2 = require("net");
    var querystring = require("querystring");
    var tls2 = require("tls");
    var { randomBytes: randomBytes2, createHash } = require("crypto");
    var { Duplex, Readable } = require("stream");
    var { URL } = require("url");
    var PerMessageDeflate2 = require_permessage_deflate();
    var Receiver2 = require_receiver();
    var Sender2 = require_sender();
    var { isBlob } = require_validation();
    var {
      BINARY_TYPES,
      CLOSE_TIMEOUT,
      EMPTY_BUFFER,
      GUID,
      kForOnEventAttribute,
      kListener,
      kStatusCode,
      kWebSocket,
      NOOP
    } = require_constants();
    var {
      EventTarget: { addEventListener, removeEventListener }
    } = require_event_target();
    var { format, parse } = require_extension();
    var { toBuffer } = require_buffer_util();
    var kAborted = /* @__PURE__ */ Symbol("kAborted");
    var protocolVersions = [8, 13];
    var readyStates = ["CONNECTING", "OPEN", "CLOSING", "CLOSED"];
    var subprotocolRegex = /^[!#$%&'*+\-.0-9A-Z^_`|a-z~]+$/;
    var WebSocket2 = class _WebSocket extends EventEmitter {
      /**
       * Create a new `WebSocket`.
       *
       * @param {(String|URL)} address The URL to which to connect
       * @param {(String|String[])} [protocols] The subprotocols
       * @param {Object} [options] Connection options
       */
      constructor(address, protocols, options2) {
        super();
        this._binaryType = BINARY_TYPES[0];
        this._closeCode = 1006;
        this._closeFrameReceived = false;
        this._closeFrameSent = false;
        this._closeMessage = EMPTY_BUFFER;
        this._closeTimer = null;
        this._errorEmitted = false;
        this._extensions = {};
        this._paused = false;
        this._protocol = "";
        this._readyState = _WebSocket.CONNECTING;
        this._receiver = null;
        this._sender = null;
        this._socket = null;
        if (address !== null) {
          this._bufferedAmount = 0;
          this._isServer = false;
          this._redirects = 0;
          if (protocols === void 0) {
            if (!options2 || options2.protocols === void 0) {
              protocols = [];
            } else if (Array.isArray(options2.protocols)) {
              protocols = options2.protocols;
            } else {
              protocols = [options2.protocols];
            }
          } else if (!Array.isArray(protocols)) {
            if (typeof protocols === "object" && protocols !== null) {
              options2 = protocols;
              if (options2.protocols === void 0) {
                protocols = [];
              } else if (Array.isArray(options2.protocols)) {
                protocols = options2.protocols;
              } else {
                protocols = [options2.protocols];
              }
            } else {
              protocols = [protocols];
            }
          }
          options2 = initAsClient(this, address, protocols, options2);
        } else {
          this._isServer = true;
        }
        if (options2.autoPong) {
          this._autoPong = true;
          this._autoPongComplete = () => autoPongComplete(this);
          this._pendingAutoPongs = 0;
          this._maxPendingAutoPongs = options2.maxPendingAutoPongs | 0;
        }
        this._closeTimeout = options2.closeTimeout;
      }
      /**
       * For historical reasons, the custom "nodebuffer" type is used by the default
       * instead of "blob".
       *
       * @type {String}
       */
      get binaryType() {
        return this._binaryType;
      }
      set binaryType(type) {
        if (!BINARY_TYPES.includes(type)) return;
        this._binaryType = type;
        if (this._receiver) this._receiver._binaryType = type;
      }
      /**
       * @type {Number}
       */
      get bufferedAmount() {
        if (!this._socket) return this._bufferedAmount;
        return this._socket._writableState.length + this._sender._bufferedBytes;
      }
      /**
       * @type {String}
       */
      get extensions() {
        return Object.keys(this._extensions).join();
      }
      /**
       * @type {Boolean}
       */
      get isPaused() {
        return this._paused;
      }
      /**
       * @type {Function}
       */
      /* istanbul ignore next */
      get onclose() {
        return null;
      }
      /**
       * @type {Function}
       */
      /* istanbul ignore next */
      get onerror() {
        return null;
      }
      /**
       * @type {Function}
       */
      /* istanbul ignore next */
      get onopen() {
        return null;
      }
      /**
       * @type {Function}
       */
      /* istanbul ignore next */
      get onmessage() {
        return null;
      }
      /**
       * @type {String}
       */
      get protocol() {
        return this._protocol;
      }
      /**
       * @type {Number}
       */
      get readyState() {
        return this._readyState;
      }
      /**
       * @type {String}
       */
      get url() {
        return this._url;
      }
      /**
       * Set up the socket and the internal resources.
       *
       * @param {Duplex} socket The network socket between the server and client
       * @param {Buffer} head The first packet of the upgraded stream
       * @param {Object} options Options object
       * @param {Boolean} [options.allowSynchronousEvents=false] Specifies whether
       *     any of the `'message'`, `'ping'`, and `'pong'` events can be emitted
       *     multiple times in the same tick
       * @param {Function} [options.generateMask] The function used to generate the
       *     masking key
       * @param {Number} [options.maxBufferedChunks=0] The maximum number of
       *     buffered data chunks
       * @param {Number} [options.maxFragments=0] The maximum number of message
       *     fragments
       * @param {Number} [options.maxPayload=0] The maximum allowed message size
       * @param {Boolean} [options.skipUTF8Validation=false] Specifies whether or
       *     not to skip UTF-8 validation for text and close messages
       * @private
       */
      setSocket(socket, head, options2) {
        const receiver = new Receiver2({
          allowSynchronousEvents: options2.allowSynchronousEvents,
          binaryType: this.binaryType,
          extensions: this._extensions,
          isServer: this._isServer,
          maxBufferedChunks: options2.maxBufferedChunks,
          maxFragments: options2.maxFragments,
          maxPayload: options2.maxPayload,
          skipUTF8Validation: options2.skipUTF8Validation
        });
        const sender = new Sender2(socket, this._extensions, options2.generateMask);
        this._receiver = receiver;
        this._sender = sender;
        this._socket = socket;
        receiver[kWebSocket] = this;
        sender[kWebSocket] = this;
        socket[kWebSocket] = this;
        receiver.on("conclude", receiverOnConclude);
        receiver.on("drain", receiverOnDrain);
        receiver.on("error", receiverOnError);
        receiver.on("message", receiverOnMessage);
        receiver.on("ping", receiverOnPing);
        receiver.on("pong", receiverOnPong);
        sender.onerror = senderOnError;
        if (socket.setTimeout) socket.setTimeout(0);
        if (socket.setNoDelay) socket.setNoDelay();
        if (head.length > 0) socket.unshift(head);
        socket.on("close", socketOnClose);
        socket.on("data", socketOnData);
        socket.on("end", socketOnEnd);
        socket.on("error", socketOnError);
        this._readyState = _WebSocket.OPEN;
        this.emit("open");
      }
      /**
       * Emit the `'close'` event.
       *
       * @private
       */
      emitClose() {
        if (!this._socket) {
          this._readyState = _WebSocket.CLOSED;
          this.emit("close", this._closeCode, this._closeMessage);
          return;
        }
        if (this._extensions[PerMessageDeflate2.extensionName]) {
          this._extensions[PerMessageDeflate2.extensionName].cleanup();
        }
        this._receiver.removeAllListeners();
        this._readyState = _WebSocket.CLOSED;
        this.emit("close", this._closeCode, this._closeMessage);
      }
      /**
       * Start a closing handshake.
       *
       *          +----------+   +-----------+   +----------+
       *     - - -|ws.close()|-->|close frame|-->|ws.close()|- - -
       *    |     +----------+   +-----------+   +----------+     |
       *          +----------+   +-----------+         |
       * CLOSING  |ws.close()|<--|close frame|<--+-----+       CLOSING
       *          +----------+   +-----------+   |
       *    |           |                        |   +---+        |
       *                +------------------------+-->|fin| - - - -
       *    |         +---+                      |   +---+
       *     - - - - -|fin|<---------------------+
       *              +---+
       *
       * @param {Number} [code] Status code explaining why the connection is closing
       * @param {(String|Buffer)} [data] The reason why the connection is
       *     closing
       * @public
       */
      close(code, data2) {
        if (this.readyState === _WebSocket.CLOSED) return;
        if (this.readyState === _WebSocket.CONNECTING) {
          const msg = "WebSocket was closed before the connection was established";
          abortHandshake(this, this._req, msg);
          return;
        }
        if (this.readyState === _WebSocket.CLOSING) {
          if (this._closeFrameSent && (this._closeFrameReceived || this._receiver._writableState.errorEmitted)) {
            this._socket.end();
          }
          return;
        }
        this._sender.close(code, data2, !this._isServer, (err2) => {
          if (err2) return;
          this._closeFrameSent = true;
          if (this._closeFrameReceived || this._receiver._writableState.errorEmitted) {
            this._socket.end();
          }
        });
        this._readyState = _WebSocket.CLOSING;
        setCloseTimer(this);
      }
      /**
       * Pause the socket.
       *
       * @public
       */
      pause() {
        if (this.readyState === _WebSocket.CONNECTING || this.readyState === _WebSocket.CLOSED) {
          return;
        }
        this._paused = true;
        this._socket.pause();
      }
      /**
       * Send a ping.
       *
       * @param {*} [data] The data to send
       * @param {Boolean} [mask] Indicates whether or not to mask `data`
       * @param {Function} [cb] Callback which is executed when the ping is sent
       * @public
       */
      ping(data2, mask, cb) {
        if (this.readyState === _WebSocket.CONNECTING) {
          throw new Error("WebSocket is not open: readyState 0 (CONNECTING)");
        }
        if (typeof data2 === "function") {
          cb = data2;
          data2 = mask = void 0;
        } else if (typeof mask === "function") {
          cb = mask;
          mask = void 0;
        }
        if (typeof data2 === "number") data2 = data2.toString();
        if (this.readyState !== _WebSocket.OPEN) {
          sendAfterClose(this, data2, cb);
          return;
        }
        if (mask === void 0) mask = !this._isServer;
        this._sender.ping(data2 || EMPTY_BUFFER, mask, cb);
      }
      /**
       * Send a pong.
       *
       * @param {*} [data] The data to send
       * @param {Boolean} [mask] Indicates whether or not to mask `data`
       * @param {Function} [cb] Callback which is executed when the pong is sent
       * @public
       */
      pong(data2, mask, cb) {
        if (this.readyState === _WebSocket.CONNECTING) {
          throw new Error("WebSocket is not open: readyState 0 (CONNECTING)");
        }
        if (typeof data2 === "function") {
          cb = data2;
          data2 = mask = void 0;
        } else if (typeof mask === "function") {
          cb = mask;
          mask = void 0;
        }
        if (typeof data2 === "number") data2 = data2.toString();
        if (this.readyState !== _WebSocket.OPEN) {
          sendAfterClose(this, data2, cb);
          return;
        }
        if (mask === void 0) mask = !this._isServer;
        this._sender.pong(data2 || EMPTY_BUFFER, mask, cb);
      }
      /**
       * Resume the socket.
       *
       * @public
       */
      resume() {
        if (this.readyState === _WebSocket.CONNECTING || this.readyState === _WebSocket.CLOSED) {
          return;
        }
        this._paused = false;
        if (!this._receiver._writableState.needDrain) this._socket.resume();
      }
      /**
       * Send a data message.
       *
       * @param {*} data The message to send
       * @param {Object} [options] Options object
       * @param {Boolean} [options.binary] Specifies whether `data` is binary or
       *     text
       * @param {Boolean} [options.compress] Specifies whether or not to compress
       *     `data`
       * @param {Boolean} [options.fin=true] Specifies whether the fragment is the
       *     last one
       * @param {Boolean} [options.mask] Specifies whether or not to mask `data`
       * @param {Function} [cb] Callback which is executed when data is written out
       * @public
       */
      send(data2, options2, cb) {
        if (this.readyState === _WebSocket.CONNECTING) {
          throw new Error("WebSocket is not open: readyState 0 (CONNECTING)");
        }
        if (typeof options2 === "function") {
          cb = options2;
          options2 = {};
        }
        if (typeof data2 === "number") data2 = data2.toString();
        if (this.readyState !== _WebSocket.OPEN) {
          sendAfterClose(this, data2, cb);
          return;
        }
        const opts = {
          binary: typeof data2 !== "string",
          mask: !this._isServer,
          compress: true,
          fin: true,
          ...options2
        };
        if (!this._extensions[PerMessageDeflate2.extensionName]) {
          opts.compress = false;
        }
        this._sender.send(data2 || EMPTY_BUFFER, opts, cb);
      }
      /**
       * Forcibly close the connection.
       *
       * @public
       */
      terminate() {
        if (this.readyState === _WebSocket.CLOSED) return;
        if (this.readyState === _WebSocket.CONNECTING) {
          const msg = "WebSocket was closed before the connection was established";
          abortHandshake(this, this._req, msg);
          return;
        }
        if (this._socket) {
          this._readyState = _WebSocket.CLOSING;
          this._socket.destroy();
        }
      }
    };
    Object.defineProperty(WebSocket2, "CONNECTING", {
      enumerable: true,
      value: readyStates.indexOf("CONNECTING")
    });
    Object.defineProperty(WebSocket2.prototype, "CONNECTING", {
      enumerable: true,
      value: readyStates.indexOf("CONNECTING")
    });
    Object.defineProperty(WebSocket2, "OPEN", {
      enumerable: true,
      value: readyStates.indexOf("OPEN")
    });
    Object.defineProperty(WebSocket2.prototype, "OPEN", {
      enumerable: true,
      value: readyStates.indexOf("OPEN")
    });
    Object.defineProperty(WebSocket2, "CLOSING", {
      enumerable: true,
      value: readyStates.indexOf("CLOSING")
    });
    Object.defineProperty(WebSocket2.prototype, "CLOSING", {
      enumerable: true,
      value: readyStates.indexOf("CLOSING")
    });
    Object.defineProperty(WebSocket2, "CLOSED", {
      enumerable: true,
      value: readyStates.indexOf("CLOSED")
    });
    Object.defineProperty(WebSocket2.prototype, "CLOSED", {
      enumerable: true,
      value: readyStates.indexOf("CLOSED")
    });
    [
      "binaryType",
      "bufferedAmount",
      "extensions",
      "isPaused",
      "protocol",
      "readyState",
      "url"
    ].forEach((property) => {
      Object.defineProperty(WebSocket2.prototype, property, { enumerable: true });
    });
    ["open", "error", "close", "message"].forEach((method) => {
      Object.defineProperty(WebSocket2.prototype, `on${method}`, {
        enumerable: true,
        get() {
          for (const listener of this.listeners(method)) {
            if (listener[kForOnEventAttribute]) return listener[kListener];
          }
          return null;
        },
        set(handler) {
          for (const listener of this.listeners(method)) {
            if (listener[kForOnEventAttribute]) {
              this.removeListener(method, listener);
              break;
            }
          }
          if (typeof handler !== "function") return;
          this.addEventListener(method, handler, {
            [kForOnEventAttribute]: true
          });
        }
      });
    });
    WebSocket2.prototype.addEventListener = addEventListener;
    WebSocket2.prototype.removeEventListener = removeEventListener;
    module2.exports = WebSocket2;
    function initAsClient(websocket, address, protocols, options2) {
      const opts = {
        allowSynchronousEvents: true,
        autoPong: true,
        closeTimeout: CLOSE_TIMEOUT,
        protocolVersion: protocolVersions[1],
        maxBufferedChunks: 256 * 1024,
        maxFragments: 16 * 1024,
        maxPayload: 100 * 1024 * 1024,
        maxPendingAutoPongs: 60,
        skipUTF8Validation: false,
        perMessageDeflate: true,
        followRedirects: false,
        maxRedirects: 10,
        ...options2,
        socketPath: void 0,
        hostname: void 0,
        protocol: void 0,
        protocols: void 0,
        timeout: void 0,
        method: "GET",
        host: void 0,
        path: void 0,
        port: void 0
      };
      if (!protocolVersions.includes(opts.protocolVersion)) {
        throw new RangeError(
          `Unsupported protocol version: ${opts.protocolVersion} (supported versions: ${protocolVersions.join(", ")})`
        );
      }
      let parsedUrl;
      if (address instanceof URL) {
        parsedUrl = address;
      } else {
        try {
          parsedUrl = new URL(address);
        } catch {
          throw new SyntaxError(`Invalid URL: ${address}`);
        }
      }
      if (parsedUrl.protocol === "http:" || parsedUrl.protocol === "https:") {
        parsedUrl = new URL(parsedUrl);
        parsedUrl.protocol = parsedUrl.protocol === "http:" ? "ws:" : "wss:";
      }
      websocket._url = parsedUrl.href;
      const isSecure = parsedUrl.protocol === "wss:";
      const isIpcUrl = parsedUrl.protocol === "ws+unix:";
      let invalidUrlMessage;
      if (parsedUrl.protocol !== "ws:" && !isSecure && !isIpcUrl) {
        invalidUrlMessage = `The URL's protocol must be one of "ws:", "wss:", "http:", "https:", or "ws+unix:"`;
      } else if (isIpcUrl && !parsedUrl.pathname) {
        invalidUrlMessage = "The URL's pathname is empty";
      } else if (parsedUrl.hash) {
        invalidUrlMessage = "The URL contains a fragment identifier";
      }
      if (invalidUrlMessage) {
        const err2 = new SyntaxError(invalidUrlMessage);
        if (websocket._redirects === 0) {
          throw err2;
        } else {
          emitErrorAndClose(websocket, err2);
          return;
        }
      }
      const defaultPort = isSecure ? 443 : 80;
      const key = randomBytes2(16).toString("base64");
      const request = isSecure ? https.request : http2.request;
      const protocolSet = /* @__PURE__ */ new Set();
      let perMessageDeflate;
      opts.createConnection = opts.createConnection || (isSecure ? tlsConnect : netConnect);
      opts.defaultPort = opts.defaultPort || defaultPort;
      opts.port = parsedUrl.port || defaultPort;
      opts.host = parsedUrl.hostname.startsWith("[") ? parsedUrl.hostname.slice(1, -1) : parsedUrl.hostname;
      opts.headers = {
        ...opts.headers,
        "Sec-WebSocket-Version": opts.protocolVersion,
        "Sec-WebSocket-Key": key,
        Connection: "Upgrade",
        Upgrade: "websocket"
      };
      opts.path = parsedUrl.pathname + parsedUrl.search;
      opts.timeout = opts.handshakeTimeout;
      if (opts.perMessageDeflate) {
        perMessageDeflate = new PerMessageDeflate2({
          ...opts.perMessageDeflate,
          isServer: false,
          maxPayload: opts.maxPayload
        });
        opts.headers["Sec-WebSocket-Extensions"] = format({
          [PerMessageDeflate2.extensionName]: perMessageDeflate.offer()
        });
      }
      if (protocols.length) {
        for (const protocol of protocols) {
          if (typeof protocol !== "string" || !subprotocolRegex.test(protocol) || protocolSet.has(protocol)) {
            throw new SyntaxError(
              "An invalid or duplicated subprotocol was specified"
            );
          }
          protocolSet.add(protocol);
        }
        opts.headers["Sec-WebSocket-Protocol"] = protocols.join(",");
      }
      if (opts.origin) {
        if (opts.protocolVersion < 13) {
          opts.headers["Sec-WebSocket-Origin"] = opts.origin;
        } else {
          opts.headers.Origin = opts.origin;
        }
      }
      if (parsedUrl.username || parsedUrl.password) {
        const username = querystring.unescape(parsedUrl.username);
        const password = querystring.unescape(parsedUrl.password);
        opts.auth = `${username}:${password}`;
      }
      if (isIpcUrl) {
        const i2 = opts.path.indexOf(":");
        if (i2 === -1) {
          opts.socketPath = opts.path;
          opts.path = "";
        } else {
          opts.socketPath = opts.path.slice(0, i2);
          opts.path = opts.path.slice(i2 + 1);
        }
      }
      let req;
      if (opts.followRedirects) {
        if (websocket._redirects === 0) {
          websocket._originalIpc = isIpcUrl;
          websocket._originalSecure = isSecure;
          websocket._originalHostOrSocketPath = isIpcUrl ? opts.socketPath : parsedUrl.host;
          const headers = options2 && options2.headers;
          options2 = { ...options2, headers: {} };
          if (headers) {
            for (const [key2, value] of Object.entries(headers)) {
              options2.headers[key2.toLowerCase()] = value;
            }
          }
        } else if (websocket.listenerCount("redirect") === 0) {
          const isSameHost = isIpcUrl ? websocket._originalIpc ? opts.socketPath === websocket._originalHostOrSocketPath : false : websocket._originalIpc ? false : parsedUrl.host === websocket._originalHostOrSocketPath;
          if (!isSameHost || websocket._originalSecure && !isSecure) {
            delete opts.headers.authorization;
            delete opts.headers.cookie;
            if (!isSameHost) delete opts.headers.host;
            opts.auth = void 0;
          }
        }
        if (opts.auth && !options2.headers.authorization) {
          options2.headers.authorization = "Basic " + Buffer.from(opts.auth).toString("base64");
        }
        try {
          req = websocket._req = request(opts);
        } catch (err2) {
          if (websocket._redirects === 0) throw err2;
          emitErrorAndClose(websocket, err2);
          return;
        }
        if (websocket._redirects) {
          websocket.emit("redirect", websocket.url, req);
        }
      } else {
        req = websocket._req = request(opts);
      }
      if (opts.timeout) {
        req.on("timeout", () => {
          abortHandshake(websocket, req, "Opening handshake has timed out");
        });
      }
      req.on("error", (err2) => {
        if (req === null || req[kAborted]) return;
        req = websocket._req = null;
        emitErrorAndClose(websocket, err2);
      });
      req.on("response", (res) => {
        const location = res.headers.location;
        const statusCode = res.statusCode;
        if (location && opts.followRedirects && statusCode >= 300 && statusCode < 400) {
          if (++websocket._redirects > opts.maxRedirects) {
            abortHandshake(websocket, req, "Maximum redirects exceeded");
            return;
          }
          req.abort();
          let addr;
          try {
            addr = new URL(location, address);
          } catch (e) {
            const err2 = new SyntaxError(`Invalid URL: ${location}`);
            emitErrorAndClose(websocket, err2);
            return;
          }
          initAsClient(websocket, addr, protocols, options2);
        } else if (!websocket.emit("unexpected-response", req, res)) {
          abortHandshake(
            websocket,
            req,
            `Unexpected server response: ${res.statusCode}`
          );
        }
      });
      req.on("upgrade", (res, socket, head) => {
        websocket.emit("upgrade", res);
        if (websocket.readyState !== WebSocket2.CONNECTING) return;
        req = websocket._req = null;
        const upgrade = res.headers.upgrade;
        if (upgrade === void 0 || upgrade.toLowerCase() !== "websocket") {
          abortHandshake(websocket, socket, "Invalid Upgrade header");
          return;
        }
        const digest = createHash("sha1").update(key + GUID).digest("base64");
        if (res.headers["sec-websocket-accept"] !== digest) {
          abortHandshake(websocket, socket, "Invalid Sec-WebSocket-Accept header");
          return;
        }
        const serverProt = res.headers["sec-websocket-protocol"];
        let protError;
        if (serverProt !== void 0) {
          if (!protocolSet.size) {
            protError = "Server sent a subprotocol but none was requested";
          } else if (!protocolSet.has(serverProt)) {
            protError = "Server sent an invalid subprotocol";
          }
        } else if (protocolSet.size) {
          protError = "Server sent no subprotocol";
        }
        if (protError) {
          abortHandshake(websocket, socket, protError);
          return;
        }
        if (serverProt) websocket._protocol = serverProt;
        const secWebSocketExtensions = res.headers["sec-websocket-extensions"];
        if (secWebSocketExtensions !== void 0) {
          if (!perMessageDeflate) {
            const message = "Server sent a Sec-WebSocket-Extensions header but no extension was requested";
            abortHandshake(websocket, socket, message);
            return;
          }
          let extensions;
          try {
            extensions = parse(secWebSocketExtensions);
          } catch (err2) {
            const message = "Invalid Sec-WebSocket-Extensions header";
            abortHandshake(websocket, socket, message);
            return;
          }
          const extensionNames = Object.keys(extensions);
          if (extensionNames.length !== 1 || extensionNames[0] !== PerMessageDeflate2.extensionName) {
            const message = "Server indicated an extension that was not requested";
            abortHandshake(websocket, socket, message);
            return;
          }
          try {
            perMessageDeflate.accept(extensions[PerMessageDeflate2.extensionName]);
          } catch (err2) {
            const message = "Invalid Sec-WebSocket-Extensions header";
            abortHandshake(websocket, socket, message);
            return;
          }
          websocket._extensions[PerMessageDeflate2.extensionName] = perMessageDeflate;
        }
        websocket.setSocket(socket, head, {
          allowSynchronousEvents: opts.allowSynchronousEvents,
          generateMask: opts.generateMask,
          maxBufferedChunks: opts.maxBufferedChunks,
          maxFragments: opts.maxFragments,
          maxPayload: opts.maxPayload,
          skipUTF8Validation: opts.skipUTF8Validation
        });
      });
      if (opts.finishRequest) {
        opts.finishRequest(req, websocket);
      } else {
        req.end();
      }
      return opts;
    }
    function emitErrorAndClose(websocket, err2) {
      websocket._readyState = WebSocket2.CLOSING;
      websocket._errorEmitted = true;
      websocket.emit("error", err2);
      websocket.emitClose();
    }
    function netConnect(options2) {
      options2.path = options2.socketPath;
      return net2.connect(options2);
    }
    function tlsConnect(options2) {
      options2.path = void 0;
      if (!options2.servername && options2.servername !== "") {
        options2.servername = net2.isIP(options2.host) ? "" : options2.host;
      }
      return tls2.connect(options2);
    }
    function abortHandshake(websocket, stream, message) {
      websocket._readyState = WebSocket2.CLOSING;
      const err2 = new Error(message);
      Error.captureStackTrace(err2, abortHandshake);
      if (stream.setHeader) {
        stream[kAborted] = true;
        stream.abort();
        if (stream.socket && !stream.socket.destroyed) {
          stream.socket.destroy();
        }
        process.nextTick(emitErrorAndClose, websocket, err2);
      } else {
        stream.destroy(err2);
        stream.once("error", websocket.emit.bind(websocket, "error"));
        stream.once("close", websocket.emitClose.bind(websocket));
      }
    }
    function sendAfterClose(websocket, data2, cb) {
      if (data2) {
        const length = isBlob(data2) ? data2.size : toBuffer(data2).length;
        if (websocket._socket) websocket._sender._bufferedBytes += length;
        else websocket._bufferedAmount += length;
      }
      if (cb) {
        const err2 = new Error(
          `WebSocket is not open: readyState ${websocket.readyState} (${readyStates[websocket.readyState]})`
        );
        process.nextTick(cb, err2);
      }
    }
    function receiverOnConclude(code, reason) {
      const websocket = this[kWebSocket];
      websocket._closeFrameReceived = true;
      websocket._closeCode = code;
      if (reason.length === 0) {
        websocket._closeMessage = EMPTY_BUFFER;
      } else {
        websocket._closeMessage = Buffer.allocUnsafeSlow(reason.length);
        websocket._closeMessage.set(reason);
      }
      if (websocket._socket[kWebSocket] === void 0) return;
      websocket._socket.removeListener("data", socketOnData);
      process.nextTick(resume, websocket._socket);
      if (code === 1005) websocket.close();
      else websocket.close(code, reason);
    }
    function receiverOnDrain() {
      const websocket = this[kWebSocket];
      if (!websocket.isPaused) websocket._socket.resume();
    }
    function receiverOnError(err2) {
      const websocket = this[kWebSocket];
      if (websocket._socket[kWebSocket] !== void 0) {
        websocket._socket.removeListener("data", socketOnData);
        process.nextTick(resume, websocket._socket);
        websocket.close(err2[kStatusCode]);
      }
      if (!websocket._errorEmitted) {
        websocket._errorEmitted = true;
        websocket.emit("error", err2);
      }
    }
    function receiverOnFinish() {
      this[kWebSocket].emitClose();
    }
    function receiverOnMessage(data2, isBinary) {
      this[kWebSocket].emit("message", data2, isBinary);
    }
    function receiverOnPing(data2) {
      const websocket = this[kWebSocket];
      if (websocket._autoPong && websocket.readyState === WebSocket2.OPEN) {
        if (websocket._maxPendingAutoPongs > 0 && websocket._pendingAutoPongs >= websocket._maxPendingAutoPongs) {
          websocket.terminate();
        } else {
          websocket._pendingAutoPongs++;
          websocket.pong(data2, !this._isServer, websocket._autoPongComplete);
        }
      }
      websocket.emit("ping", data2);
    }
    function autoPongComplete(websocket) {
      websocket._pendingAutoPongs--;
    }
    function receiverOnPong(data2) {
      this[kWebSocket].emit("pong", data2);
    }
    function resume(stream) {
      stream.resume();
    }
    function senderOnError(err2) {
      const websocket = this[kWebSocket];
      if (websocket.readyState === WebSocket2.CLOSED) return;
      if (websocket.readyState === WebSocket2.OPEN) {
        websocket._readyState = WebSocket2.CLOSING;
        setCloseTimer(websocket);
      }
      this._socket.end();
      if (!websocket._errorEmitted) {
        websocket._errorEmitted = true;
        websocket.emit("error", err2);
      }
    }
    function setCloseTimer(websocket) {
      websocket._closeTimer = setTimeout(
        websocket._socket.destroy.bind(websocket._socket),
        websocket._closeTimeout
      );
    }
    function socketOnClose() {
      const websocket = this[kWebSocket];
      this.removeListener("close", socketOnClose);
      this.removeListener("data", socketOnData);
      this.removeListener("end", socketOnEnd);
      websocket._readyState = WebSocket2.CLOSING;
      if (!this._readableState.endEmitted && !websocket._closeFrameReceived && !websocket._receiver._writableState.errorEmitted && this._readableState.length !== 0) {
        const chunk = this.read(this._readableState.length);
        websocket._receiver.write(chunk);
      }
      websocket._receiver.end();
      this[kWebSocket] = void 0;
      clearTimeout(websocket._closeTimer);
      if (websocket._receiver._writableState.finished || websocket._receiver._writableState.errorEmitted) {
        websocket.emitClose();
      } else {
        websocket._receiver.on("error", receiverOnFinish);
        websocket._receiver.on("finish", receiverOnFinish);
      }
    }
    function socketOnData(chunk) {
      if (!this[kWebSocket]._receiver.write(chunk)) {
        this.pause();
      }
    }
    function socketOnEnd() {
      const websocket = this[kWebSocket];
      websocket._readyState = WebSocket2.CLOSING;
      websocket._receiver.end();
      this.end();
    }
    function socketOnError() {
      const websocket = this[kWebSocket];
      this.removeListener("error", socketOnError);
      this.on("error", NOOP);
      if (websocket) {
        websocket._readyState = WebSocket2.CLOSING;
        this.destroy();
      }
    }
  }
});

// node_modules/ws/lib/stream.js
var require_stream = __commonJS({
  "node_modules/ws/lib/stream.js"(exports2, module2) {
    "use strict";
    var WebSocket2 = require_websocket();
    var { Duplex } = require("stream");
    function emitClose(stream) {
      stream.emit("close");
    }
    function duplexOnEnd() {
      if (!this.destroyed && this._writableState.finished) {
        this.destroy();
      }
    }
    function duplexOnError(err2) {
      this.removeListener("error", duplexOnError);
      this.destroy();
      if (this.listenerCount("error") === 0) {
        this.emit("error", err2);
      }
    }
    function createWebSocketStream2(ws, options2) {
      let terminateOnDestroy = true;
      const duplex = new Duplex({
        ...options2,
        autoDestroy: false,
        emitClose: false,
        objectMode: false,
        writableObjectMode: false
      });
      ws.on("message", function message(msg, isBinary) {
        const data2 = !isBinary && duplex._readableState.objectMode ? msg.toString() : msg;
        if (!duplex.push(data2)) ws.pause();
      });
      ws.once("error", function error(err2) {
        if (duplex.destroyed) return;
        terminateOnDestroy = false;
        duplex.destroy(err2);
      });
      ws.once("close", function close() {
        if (duplex.destroyed) return;
        duplex.push(null);
      });
      duplex._destroy = function(err2, callback) {
        if (ws.readyState === ws.CLOSED) {
          callback(err2);
          process.nextTick(emitClose, duplex);
          return;
        }
        let called = false;
        ws.once("error", function error(err3) {
          called = true;
          callback(err3);
        });
        ws.once("close", function close() {
          if (!called) callback(err2);
          process.nextTick(emitClose, duplex);
        });
        if (terminateOnDestroy) ws.terminate();
      };
      duplex._final = function(callback) {
        if (ws.readyState === ws.CONNECTING) {
          ws.once("open", function open() {
            duplex._final(callback);
          });
          return;
        }
        if (ws._socket === null) return;
        if (ws._socket._writableState.finished) {
          callback();
          if (duplex._readableState.endEmitted) duplex.destroy();
        } else {
          ws._socket.once("finish", function finish() {
            callback();
          });
          ws.close();
        }
      };
      duplex._read = function() {
        if (ws.isPaused) ws.resume();
      };
      duplex._write = function(chunk, encoding, callback) {
        if (ws.readyState === ws.CONNECTING) {
          ws.once("open", function open() {
            duplex._write(chunk, encoding, callback);
          });
          return;
        }
        ws.send(chunk, callback);
      };
      duplex.on("end", duplexOnEnd);
      duplex.on("error", duplexOnError);
      return duplex;
    }
    module2.exports = createWebSocketStream2;
  }
});

// node_modules/ws/lib/subprotocol.js
var require_subprotocol = __commonJS({
  "node_modules/ws/lib/subprotocol.js"(exports2, module2) {
    "use strict";
    var { tokenChars } = require_validation();
    function parse(header) {
      const protocols = /* @__PURE__ */ new Set();
      let start = -1;
      let end = -1;
      let i2 = 0;
      for (i2; i2 < header.length; i2++) {
        const code = header.charCodeAt(i2);
        if (end === -1 && tokenChars[code] === 1) {
          if (start === -1) start = i2;
        } else if (i2 !== 0 && (code === 32 || code === 9)) {
          if (end === -1 && start !== -1) end = i2;
        } else if (code === 44) {
          if (start === -1) {
            throw new SyntaxError(`Unexpected character at index ${i2}`);
          }
          if (end === -1) end = i2;
          const protocol2 = header.slice(start, end);
          if (protocols.has(protocol2)) {
            throw new SyntaxError(`The "${protocol2}" subprotocol is duplicated`);
          }
          protocols.add(protocol2);
          start = end = -1;
        } else {
          throw new SyntaxError(`Unexpected character at index ${i2}`);
        }
      }
      if (start === -1 || end !== -1) {
        throw new SyntaxError("Unexpected end of input");
      }
      const protocol = header.slice(start, i2);
      if (protocols.has(protocol)) {
        throw new SyntaxError(`The "${protocol}" subprotocol is duplicated`);
      }
      protocols.add(protocol);
      return protocols;
    }
    module2.exports = { parse };
  }
});

// node_modules/ws/lib/websocket-server.js
var require_websocket_server = __commonJS({
  "node_modules/ws/lib/websocket-server.js"(exports2, module2) {
    "use strict";
    var EventEmitter = require("events");
    var http2 = require("http");
    var { Duplex } = require("stream");
    var { createHash } = require("crypto");
    var extension2 = require_extension();
    var PerMessageDeflate2 = require_permessage_deflate();
    var subprotocol2 = require_subprotocol();
    var WebSocket2 = require_websocket();
    var { CLOSE_TIMEOUT, GUID, kWebSocket } = require_constants();
    var keyRegex = /^[+/0-9A-Za-z]{22}==$/;
    var RUNNING = 0;
    var CLOSING = 1;
    var CLOSED = 2;
    var WebSocketServer2 = class extends EventEmitter {
      /**
       * Create a `WebSocketServer` instance.
       *
       * @param {Object} options Configuration options
       * @param {Boolean} [options.allowSynchronousEvents=true] Specifies whether
       *     any of the `'message'`, `'ping'`, and `'pong'` events can be emitted
       *     multiple times in the same tick
       * @param {Boolean} [options.autoPong=true] Specifies whether or not to
       *     automatically send a pong in response to a ping
       * @param {Number} [options.backlog=511] The maximum length of the queue of
       *     pending connections
       * @param {Boolean} [options.clientTracking=true] Specifies whether or not to
       *     track clients
       * @param {Number} [options.closeTimeout=30000] Duration in milliseconds to
       *     wait for the closing handshake to finish after `websocket.close()` is
       *     called
       * @param {Function} [options.handleProtocols] A hook to handle protocols
       * @param {String} [options.host] The hostname where to bind the server
       * @param {Number} [options.maxBufferedChunks=262144] The maximum number of
       *     buffered data chunks
       * @param {Number} [options.maxFragments=16384] The maximum number of message
       *     fragments
       * @param {Number} [options.maxPayload=104857600] The maximum allowed message
       *     size
       * @param {Number} [options.maxPendingAutoPongs=60] The maximum number of
       *     pending automatic pongs
       * @param {Boolean} [options.noServer=false] Enable no server mode
       * @param {String} [options.path] Accept only connections matching this path
       * @param {(Boolean|Object)} [options.perMessageDeflate=false] Enable/disable
       *     permessage-deflate
       * @param {Number} [options.port] The port where to bind the server
       * @param {(http.Server|https.Server)} [options.server] A pre-created HTTP/S
       *     server to use
       * @param {Boolean} [options.skipUTF8Validation=false] Specifies whether or
       *     not to skip UTF-8 validation for text and close messages
       * @param {Function} [options.verifyClient] A hook to reject connections
       * @param {Function} [options.WebSocket=WebSocket] Specifies the `WebSocket`
       *     class to use. It must be the `WebSocket` class or class that extends it
       * @param {Function} [callback] A listener for the `listening` event
       */
      constructor(options2, callback) {
        super();
        options2 = {
          allowSynchronousEvents: true,
          autoPong: true,
          maxBufferedChunks: 256 * 1024,
          maxFragments: 16 * 1024,
          maxPayload: 100 * 1024 * 1024,
          maxPendingAutoPongs: 60,
          skipUTF8Validation: false,
          perMessageDeflate: false,
          handleProtocols: null,
          clientTracking: true,
          closeTimeout: CLOSE_TIMEOUT,
          verifyClient: null,
          noServer: false,
          backlog: null,
          // use default (511 as implemented in net.js)
          server: null,
          host: null,
          path: null,
          port: null,
          WebSocket: WebSocket2,
          ...options2
        };
        if (options2.port == null && !options2.server && !options2.noServer || options2.port != null && (options2.server || options2.noServer) || options2.server && options2.noServer) {
          throw new TypeError(
            'One and only one of the "port", "server", or "noServer" options must be specified'
          );
        }
        if (options2.port != null) {
          this._server = http2.createServer((req, res) => {
            const body = http2.STATUS_CODES[426];
            res.writeHead(426, {
              "Content-Length": body.length,
              "Content-Type": "text/plain"
            });
            res.end(body);
          });
          this._server.listen(
            options2.port,
            options2.host,
            options2.backlog,
            callback
          );
        } else if (options2.server) {
          this._server = options2.server;
        }
        if (this._server) {
          const emitConnection = this.emit.bind(this, "connection");
          this._removeListeners = addListeners(this._server, {
            listening: this.emit.bind(this, "listening"),
            error: this.emit.bind(this, "error"),
            upgrade: (req, socket, head) => {
              this.handleUpgrade(req, socket, head, emitConnection);
            }
          });
        }
        if (options2.perMessageDeflate === true) options2.perMessageDeflate = {};
        if (options2.clientTracking) {
          this.clients = /* @__PURE__ */ new Set();
          this._shouldEmitClose = false;
        }
        this.options = options2;
        this._state = RUNNING;
      }
      /**
       * Returns the bound address, the address family name, and port of the server
       * as reported by the operating system if listening on an IP socket.
       * If the server is listening on a pipe or UNIX domain socket, the name is
       * returned as a string.
       *
       * @return {(Object|String|null)} The address of the server
       * @public
       */
      address() {
        if (this.options.noServer) {
          throw new Error('The server is operating in "noServer" mode');
        }
        if (!this._server) return null;
        return this._server.address();
      }
      /**
       * Stop the server from accepting new connections and emit the `'close'` event
       * when all existing connections are closed.
       *
       * @param {Function} [cb] A one-time listener for the `'close'` event
       * @public
       */
      close(cb) {
        if (this._state === CLOSED) {
          if (cb) {
            this.once("close", () => {
              cb(new Error("The server is not running"));
            });
          }
          process.nextTick(emitClose, this);
          return;
        }
        if (cb) this.once("close", cb);
        if (this._state === CLOSING) return;
        this._state = CLOSING;
        if (this.options.noServer || this.options.server) {
          if (this._server) {
            this._removeListeners();
            this._removeListeners = this._server = null;
          }
          if (this.clients) {
            if (!this.clients.size) {
              process.nextTick(emitClose, this);
            } else {
              this._shouldEmitClose = true;
            }
          } else {
            process.nextTick(emitClose, this);
          }
        } else {
          const server = this._server;
          this._removeListeners();
          this._removeListeners = this._server = null;
          server.close(() => {
            emitClose(this);
          });
        }
      }
      /**
       * See if a given request should be handled by this server instance.
       *
       * @param {http.IncomingMessage} req Request object to inspect
       * @return {Boolean} `true` if the request is valid, else `false`
       * @public
       */
      shouldHandle(req) {
        if (this.options.path) {
          const index = req.url.indexOf("?");
          const pathname = index !== -1 ? req.url.slice(0, index) : req.url;
          if (pathname !== this.options.path) return false;
        }
        return true;
      }
      /**
       * Handle a HTTP Upgrade request.
       *
       * @param {http.IncomingMessage} req The request object
       * @param {Duplex} socket The network socket between the server and client
       * @param {Buffer} head The first packet of the upgraded stream
       * @param {Function} cb Callback
       * @public
       */
      handleUpgrade(req, socket, head, cb) {
        socket.on("error", socketOnError);
        const key = req.headers["sec-websocket-key"];
        const upgrade = req.headers.upgrade;
        const version = req.headers["sec-websocket-version"];
        if (req.method !== "GET") {
          const message = "Invalid HTTP method";
          abortHandshakeOrEmitwsClientError(this, req, socket, 405, message);
          return;
        }
        if (upgrade === void 0 || upgrade.toLowerCase() !== "websocket") {
          const message = "Invalid Upgrade header";
          abortHandshakeOrEmitwsClientError(this, req, socket, 400, message);
          return;
        }
        if (key === void 0 || !keyRegex.test(key)) {
          const message = "Missing or invalid Sec-WebSocket-Key header";
          abortHandshakeOrEmitwsClientError(this, req, socket, 400, message);
          return;
        }
        if (version !== "13" && version !== "8") {
          const message = "Missing or invalid Sec-WebSocket-Version header";
          abortHandshakeOrEmitwsClientError(this, req, socket, 400, message, {
            "Sec-WebSocket-Version": "13, 8"
          });
          return;
        }
        if (!this.shouldHandle(req)) {
          abortHandshake(socket, 400);
          return;
        }
        const secWebSocketProtocol = req.headers["sec-websocket-protocol"];
        let protocols = /* @__PURE__ */ new Set();
        if (secWebSocketProtocol !== void 0) {
          try {
            protocols = subprotocol2.parse(secWebSocketProtocol);
          } catch (err2) {
            const message = "Invalid Sec-WebSocket-Protocol header";
            abortHandshakeOrEmitwsClientError(this, req, socket, 400, message);
            return;
          }
        }
        const secWebSocketExtensions = req.headers["sec-websocket-extensions"];
        const extensions = {};
        if (this.options.perMessageDeflate && secWebSocketExtensions !== void 0) {
          const perMessageDeflate = new PerMessageDeflate2({
            ...this.options.perMessageDeflate,
            isServer: true,
            maxPayload: this.options.maxPayload
          });
          try {
            const offers = extension2.parse(secWebSocketExtensions);
            if (offers[PerMessageDeflate2.extensionName]) {
              perMessageDeflate.accept(offers[PerMessageDeflate2.extensionName]);
              extensions[PerMessageDeflate2.extensionName] = perMessageDeflate;
            }
          } catch (err2) {
            const message = "Invalid or unacceptable Sec-WebSocket-Extensions header";
            abortHandshakeOrEmitwsClientError(this, req, socket, 400, message);
            return;
          }
        }
        if (this.options.verifyClient) {
          const info = {
            origin: req.headers[`${version === "8" ? "sec-websocket-origin" : "origin"}`],
            secure: !!(req.socket.authorized || req.socket.encrypted),
            req
          };
          if (this.options.verifyClient.length === 2) {
            this.options.verifyClient(info, (verified, code, message, headers) => {
              if (!verified) {
                return abortHandshake(socket, code || 401, message, headers);
              }
              this.completeUpgrade(
                extensions,
                key,
                protocols,
                req,
                socket,
                head,
                cb
              );
            });
            return;
          }
          if (!this.options.verifyClient(info)) return abortHandshake(socket, 401);
        }
        this.completeUpgrade(extensions, key, protocols, req, socket, head, cb);
      }
      /**
       * Upgrade the connection to WebSocket.
       *
       * @param {Object} extensions The accepted extensions
       * @param {String} key The value of the `Sec-WebSocket-Key` header
       * @param {Set} protocols The subprotocols
       * @param {http.IncomingMessage} req The request object
       * @param {Duplex} socket The network socket between the server and client
       * @param {Buffer} head The first packet of the upgraded stream
       * @param {Function} cb Callback
       * @throws {Error} If called more than once with the same socket
       * @private
       */
      completeUpgrade(extensions, key, protocols, req, socket, head, cb) {
        if (!socket.readable || !socket.writable) return socket.destroy();
        if (socket[kWebSocket]) {
          throw new Error(
            "server.handleUpgrade() was called more than once with the same socket, possibly due to a misconfiguration"
          );
        }
        if (this._state > RUNNING) return abortHandshake(socket, 503);
        const digest = createHash("sha1").update(key + GUID).digest("base64");
        const headers = [
          "HTTP/1.1 101 Switching Protocols",
          "Upgrade: websocket",
          "Connection: Upgrade",
          `Sec-WebSocket-Accept: ${digest}`
        ];
        const ws = new this.options.WebSocket(null, void 0, this.options);
        if (protocols.size) {
          const protocol = this.options.handleProtocols ? this.options.handleProtocols(protocols, req) : protocols.values().next().value;
          if (protocol) {
            headers.push(`Sec-WebSocket-Protocol: ${protocol}`);
            ws._protocol = protocol;
          }
        }
        if (extensions[PerMessageDeflate2.extensionName]) {
          const params = extensions[PerMessageDeflate2.extensionName].params;
          const value = extension2.format({
            [PerMessageDeflate2.extensionName]: [params]
          });
          headers.push(`Sec-WebSocket-Extensions: ${value}`);
          ws._extensions = extensions;
        }
        this.emit("headers", headers, req);
        socket.write(headers.concat("\r\n").join("\r\n"));
        socket.removeListener("error", socketOnError);
        ws.setSocket(socket, head, {
          allowSynchronousEvents: this.options.allowSynchronousEvents,
          maxBufferedChunks: this.options.maxBufferedChunks,
          maxFragments: this.options.maxFragments,
          maxPayload: this.options.maxPayload,
          skipUTF8Validation: this.options.skipUTF8Validation
        });
        if (this.clients) {
          this.clients.add(ws);
          ws.on("close", () => {
            this.clients.delete(ws);
            if (this._shouldEmitClose && !this.clients.size) {
              process.nextTick(emitClose, this);
            }
          });
        }
        cb(ws, req);
      }
    };
    module2.exports = WebSocketServer2;
    function addListeners(server, map) {
      for (const event of Object.keys(map)) server.on(event, map[event]);
      return function removeListeners() {
        for (const event of Object.keys(map)) {
          server.removeListener(event, map[event]);
        }
      };
    }
    function emitClose(server) {
      server._state = CLOSED;
      server.emit("close");
    }
    function socketOnError() {
      this.destroy();
    }
    function abortHandshake(socket, code, message, headers) {
      message = message || http2.STATUS_CODES[code];
      headers = {
        Connection: "close",
        "Content-Type": "text/html",
        "Content-Length": Buffer.byteLength(message),
        ...headers
      };
      socket.once("finish", socket.destroy);
      socket.end(
        `HTTP/1.1 ${code} ${http2.STATUS_CODES[code]}\r
` + Object.keys(headers).map((h) => `${h}: ${headers[h]}`).join("\r\n") + "\r\n\r\n" + message
      );
    }
    function abortHandshakeOrEmitwsClientError(server, req, socket, code, message, headers) {
      if (server.listenerCount("wsClientError")) {
        const err2 = new Error(message);
        Error.captureStackTrace(err2, abortHandshakeOrEmitwsClientError);
        server.emit("wsClientError", err2, socket, req);
      } else {
        abortHandshake(socket, code, message, headers);
      }
    }
  }
});

// src/server/main.ts
var import_node_fs5 = __toESM(require("node:fs"));
var import_node_path5 = __toESM(require("node:path"));

// node_modules/ws/wrapper.mjs
var import_stream = __toESM(require_stream(), 1);
var import_extension = __toESM(require_extension(), 1);
var import_permessage_deflate = __toESM(require_permessage_deflate(), 1);
var import_receiver = __toESM(require_receiver(), 1);
var import_sender = __toESM(require_sender(), 1);
var import_subprotocol = __toESM(require_subprotocol(), 1);
var import_websocket = __toESM(require_websocket(), 1);
var import_websocket_server = __toESM(require_websocket_server(), 1);

// src/game/buildings.ts
var BUILDINGS = [
  { type: "city", name: "Stadt", glyph: "\u2302", desc: "+15k Heer-Obergrenze, +25 Gold/s", baseCost: 2e4, costFactor: 1.9, capturable: true, radius: 15 },
  { type: "market", name: "Markt", glyph: "\xA4", desc: "+60 Gold/s und mehr Gold aus Land", baseCost: 12e3, costFactor: 1.7, capturable: true, radius: 15 },
  { type: "barracks", name: "Kaserne", glyph: "\u2694", desc: "+12 % Heer-Wachstum", baseCost: 15e3, costFactor: 1.8, capturable: false, radius: 15 },
  { type: "fort", name: "Festung", glyph: "\u26C9", desc: "Verteidigung \xD72,2 im Umkreis", baseCost: 1e4, costFactor: 1.5, capturable: false, radius: 30 },
  { type: "port", name: "Hafen", glyph: "\u2693", desc: "+1 Flotte, Schiffe 60 % schneller", baseCost: 12e3, costFactor: 1.6, capturable: true, coastal: true, radius: 15 },
  { type: "silo", name: "Raketensilo", glyph: "\u25B2", desc: "N\xF6tig f\xFCr Bomben und Atombomben", baseCost: 5e4, costFactor: 2, capturable: false, radius: 15 },
  { type: "sam", name: "Luftabwehr", glyph: "\u2295", desc: "Schie\xDFt Bomben und Flieger im Umkreis von 50 ab", baseCost: 25e3, costFactor: 1.7, capturable: false, radius: 50 },
  { type: "airport", name: "Flughafen", glyph: "\u2708", desc: "Startplatz f\xFCr 2 Flieger (Reichweite 450)", baseCost: 15e3, costFactor: 1.7, capturable: true, radius: 15 }
];
var BUILDING = Object.fromEntries(BUILDINGS.map((b) => [b.type, b]));
var WEAPONS = {
  bomb: { type: "bomb", name: "Bombe", cost: 15e3, radius: 9, speed: 3 },
  nuke: { type: "nuke", name: "Atombombe", cost: 12e4, radius: 30, speed: 2 }
};
var WARSHIP = { cost: 25e3, hp: 1e3, range: 30, patrol: 35, speed: 1, damage: 120, reload: 10, repair: 0.015 };
var TRADE_INTERVAL = 150;
var OMNI_COST = 5e7;
var ALLIANCE_SECONDS = 300;
var TRAITOR_SECONDS = 180;
var SAM = { range: 50, cooldown: 25 };
var AIR = { range: 450, perAirport: 2, hp: 100, flak: 34, flakCooldown: 1, speed: 2.2 };
var ROAD = { far: 62, strait: 9, bay: 40 };

// src/game/rules.ts
var RULE_VALUES = {
  alliances: [true, false],
  allianceTime: [120, ALLIANCE_SECONDS, 600, 0],
  traitor: [0, TRAITOR_SECONDS, 600],
  donations: [true, false],
  maxLevel: [1, 3, 5],
  bombs: [true, false],
  nukes: [true, false],
  omni: [0, 5e6, OMNI_COST],
  warships: [true, false],
  trade: [true, false],
  boats: [1, 3, 6, 12],
  income: [0.5, 1, 2, 3],
  growth: [0.5, 1, 1.5, 2],
  prices: [0.5, 1, 2],
  defense: [0.7, 1, 1.5],
  startGold: [0, 25e3, 1e5],
  terrain: [true, false],
  peace: [0, 60, 180, 300],
  conquest: [false, true],
  target: [0, 30, 35, 40, 45, 50, 55, 60, 65, 70, 75, 80, 85, 90, 95]
};
var STANDARD = Object.freeze({
  alliances: true,
  allianceTime: ALLIANCE_SECONDS,
  traitor: TRAITOR_SECONDS,
  donations: true,
  noBuild: [],
  maxLevel: 5,
  bombs: true,
  nukes: true,
  omni: OMNI_COST,
  warships: true,
  trade: true,
  boats: 3,
  income: 1,
  growth: 1,
  prices: 1,
  defense: 1,
  startGold: 0,
  terrain: true,
  peace: 0,
  conquest: false,
  target: 0
});
function ruleChanges(raw) {
  const src = raw && typeof raw === "object" ? raw : {}, out = {};
  for (const [k, values] of Object.entries(RULE_VALUES)) {
    const v = src[k];
    if (v !== STANDARD[k] && values.includes(v)) out[k] = v;
  }
  const no = Array.isArray(src.noBuild) ? BUILDINGS.map((b) => b.type).filter((t) => src.noBuild.includes(t)) : [];
  if (no.length) out.noBuild = no;
  return out;
}
function fullRules(raw) {
  return { ...STANDARD, ...ruleChanges(raw) };
}
function ruleBuildable(r, type) {
  if (r.noBuild.includes(type)) return false;
  if (type === "silo") return r.bombs || r.nukes;
  if (type === "sam") return ruleBuildable(r, "silo") || ruleBuildable(r, "airport");
  return true;
}

// src/net/protocol.ts
var COMMANDS = {
  orderAttack: ["ich", "feld", "anteil?"],
  omniAttack: ["ich"],
  orderBoat: ["ich", "feld", "anteil?"],
  retreat: ["ich", "reich"],
  build: ["ich", "feld", "gebaeude"],
  upgradeBuilding: ["ich", "feld"],
  sellBuilding: ["ich", "feld"],
  setTax: ["ich", "feld", "richtung"],
  armCity: ["ich", "feld"],
  levy: ["ich", "feld"],
  fortAlarm: ["ich", "feld"],
  launchMissile: ["ich", "feld", "waffe"],
  launchPlane: ["ich", "feld", "anteil?"],
  launchWarship: ["ich", "feld"],
  setTrade: ["ich", "feld", "anaus"],
  recallWarship: ["ich", "feld"],
  moveWarship: ["ich", "feld", "feld"],
  offerAlliance: ["ich", "reich"],
  breakAlliance: ["ich", "reich"],
  acceptAlliance: ["reich", "ich"],
  declineAlliance: ["reich", "ich"],
  donate: ["ich", "reich", "anteil"],
  donateGold: ["ich", "reich", "anteil"],
  callForHelp: ["ich", "reich"],
  setAttackRatio: ["ich", "anteil"],
  spawn: ["ich", "feld"]
};
var SYSTEM_COMMANDS = /* @__PURE__ */ new Set(["autoSpawn", "startPlay", "setControlled", "entscheide", "abgleich"]);
var hat = (o, k) => Object.prototype.hasOwnProperty.call(o, k);
var ganz = (v, bis) => typeof v === "number" && Number.isInteger(v) && v >= 0 && v < bis;
function gueltig(g, art, v) {
  switch (art) {
    case "ich":
      return true;
    case "reich":
      return ganz(v, g.players.length) && v > 0;
    case "feld":
      return ganz(v, g.N);
    case "anteil?":
      return v === void 0 || v === null || gueltig(g, "anteil", v);
    case "anteil":
      return typeof v === "number" && v > 0 && v <= 1;
    // NaN und Unendlich scheitern schon am Vergleich
    case "gebaeude":
      return typeof v === "string" && hat(BUILDING, v);
    case "waffe":
      return typeof v === "string" && hat(WEAPONS, v);
    case "anaus":
      return typeof v === "boolean";
    case "richtung":
      return v === 1 || v === -1;
  }
}
function pruefeBefehl(g, pid, name, args2) {
  const arten = hat(COMMANDS, name) ? COMMANDS[name] : void 0, p = g.players[pid];
  if (!arten || !Array.isArray(args2) || !p || pid < 1 || !p.alive) return null;
  if (name !== "setAttackRatio" && (name === "spawn" ? g.phase !== "spawn" : g.phase !== "play")) return null;
  const a = [];
  for (let i2 = 0; i2 < arten.length; i2++) {
    if (!gueltig(g, arten[i2], args2[i2])) return null;
    a.push(arten[i2] === "ich" ? pid : args2[i2] ?? void 0);
  }
  return a;
}
function applyCommand(g, cmd, orig) {
  const [pid, name, args2] = cmd;
  const fn = orig?.[name] ?? g[name];
  if (typeof fn !== "function") return;
  if (pid === 0) {
    if (SYSTEM_COMMANDS.has(name)) try {
      fn.apply(g, args2);
    } catch (e) {
      console.warn("Systembefehl", name, e);
    }
    return;
  }
  const a = pruefeBefehl(g, pid, name, args2);
  if (a) try {
    fn.apply(g, a);
  } catch (e) {
    console.warn("Befehl", name, e);
  }
}
function hashGame(g) {
  let h = 2166136261 >>> 0;
  const mix = (v) => {
    h ^= v & 4294967295;
    h = Math.imul(h, 16777619) >>> 0;
  };
  mix(g.tick);
  mix(g.spawnTicks);
  for (let i2 = 0; i2 < g.N; i2 += 3) mix(g.owner[i2]);
  for (const p of g.players) {
    mix(Math.floor(p.troops));
    mix(Math.floor(p.gold));
    mix(p.alive ? 1 : 0);
  }
  for (const t of g.towers) {
    mix(t.owner);
    mix(t.hold);
  }
  mix(g.winner);
  mix(g.attacks.length);
  mix(g.boats.length);
  mix(g.planes.length);
  mix(g.buildings.size);
  return h >>> 0;
}
var DEFAULT_SETTINGS = { map: "europe", bots: 12, skill: 1, victory: 0.8, spread: "fill", mode: "lobby", teams: 0, regeln: {}, offen: false, zuschauer: true, chat: true };
var MAX_HUMANS = 30;
var MAX_BOTS = 65;
var MAX_TEAM = MAX_HUMANS / 2;
var SIEG_VON = 0.3;
var SIEG_BIS = 0.95;
var STUFEN = [0, 0.5, 1, 2];
function pruefeEinstellungen(roh, old, orte2, arena2) {
  const s = roh && typeof roh === "object" ? roh : {};
  const zahl2 = (v, alt) => typeof v === "number" && Number.isFinite(v) ? v : alt, wahr = (v, alt) => typeof v === "boolean" ? v : alt;
  const map = typeof s.map === "string" && orte2(s.map) > 0 ? s.map : old.map, platz = orte2(map), duell = (s.mode === "duel" || s.mode === "lobby" ? s.mode : old.mode) === "duel", eng = duell || arena2(map);
  const regeln = "regeln" in s ? ruleChanges(s.regeln) : { ...old.regeln };
  delete regeln.target;
  let teams = Math.floor(zahl2(s.teams, old.teams));
  teams = eng || teams < 2 ? 0 : Math.min(teams, MAX_TEAM, Math.max(2, Math.floor(platz / 2)));
  const skill = zahl2(s.skill, old.skill);
  return {
    map,
    mode: duell ? "duel" : "lobby",
    teams,
    regeln,
    bots: eng ? 0 : Math.max(0, Math.min(MAX_BOTS, platz, Math.floor(zahl2(s.bots, old.bots)))),
    skill: STUFEN.includes(skill) ? skill : old.skill,
    victory: Math.round(Math.max(SIEG_VON, Math.min(SIEG_BIS, zahl2(s.victory, old.victory))) * 100) / 100,
    spread: s.spread === "fill" || s.spread === "free" ? s.spread : old.spread,
    offen: !duell && wahr(s.offen, old.offen),
    zuschauer: wahr(s.zuschauer, old.zuschauer),
    chat: wahr(s.chat, old.chat)
  };
}
var CLAN_ARTEN = { duell: { mode: "duel", teams: 0 }, zwei: { mode: "lobby", teams: 2 }, drei: { mode: "lobby", teams: 3 }, offen: { mode: "lobby", teams: 0 } };
var RUFE = ["Hallo zusammen!", "Viel Gl\xFCck!", "Gut gespielt!", "Danke!", "Ja", "Nein", "Greif an!", "Hilf mir, bitte!", "Zieh dich zur\xFCck!", "Wollen wir uns verb\xFCnden?", "Ich bin gleich zur\xFCck.", "Vorsicht!"];
var CHAT_LAENGE = 200;
var INVITE_MS = 3 * 6e4;
var PROTOCOL_VERSION = 5;

// src/server/stand.ts
var import_node_fs = __toESM(require("node:fs"));
var import_node_path = __toESM(require("node:path"));

// src/server/chatwoerter.ts
var WOERTER = {
  hass: `
    neger negern negers negerin* nigger* nigga* niggah* niga nigas kanake kanaken kanacke* kameltreiber schwuchtel* transen tunte tunten judensau* saujude* judenschwein* drecksjude*
    scheissjude* zigeunerpack* dreckszigeuner* schlitzauge* bimbo bimbos untermensch* siegheil* hitlergruss* vergast vergasen judenvergas* mongo mongos missgeburt* spasti spastis spast spasten
    faggot* fag fags fagot fagots tranny trannies chink chinks gook gooks kike kikes spic spics wetback* paki pakis coon coons raghead* towelhead* sandnigg* dyke dykes shemale* wigger*
    maricon maricones marica maricas sudaca sudacas machupichu negrata* moromierda bollera bolleras travelo travelos
    viado viados viadinho* sapatao traveco*
    bougnoul* bicot bicots tapette tapettes tarlouze* tafiole* youpin* chinetoque* gouine*
    \u043F\u0438\u0434\u043E\u0440* \u043F\u0438\u0434\u0430\u0440* \u043F\u0438\u0434\u043E\u0440\u0430\u0441* \u043F\u0438\u0434\u0440 \u043F\u0438\u0434\u0440\u0438\u043B\u0430* \u043F\u0435\u0434\u0438\u043A* \u043F\u0435\u0434\u0440\u0438\u043B\u0430* \u0433\u043E\u043C\u043E\u0441\u0435\u043A* \u0447\u0435\u0440\u043D\u043E\u0436\u043E\u043F* \u0447\u0443\u0440\u043A\u0430 \u0447\u0443\u0440\u043A\u0438 \u0447\u0443\u0440\u043E\u043A \u0445\u0430\u0447\u0438\u043A* \u0436\u0438\u0434 \u0436\u0438\u0434\u044B \u0436\u0438\u0434\u043E\u0432 \u0436\u0438\u0434\u043E\u0432\u0441\u043A* \u0445\u043E\u0445\u043B\u044B \u0445\u043E\u0445\u043B\u043E\u0432 \u043A\u0430\u0446\u0430\u043F* \u043D\u0438\u0433\u0435\u0440\u044B \u043D\u0438\u0433\u0435\u0440\u043E\u0432 \u043D\u0438\u0433\u0433\u0430* \u0447\u0443\u0440\u043A\u043E\u0431\u0435\u0441* \u0443\u0437\u043A\u043E\u0433\u043B\u0430\u0437*
    ciota cioty czarnuch* brudas brudasy zydek zydki parch parchy
    ibne ibneler nonnoso frocio froci ricchione* poponar* poponari peder pederi`,
  sexuell: `
    ficken fuecken ficcen fikken fikk* fick* ficker* fickt gefickt fickst gfickt fotze* votze* fotzn muschi muschis schwanzlutsch* lutschmein* penis penisse titten tittchen moepse pimmel* wichsen wichst gewichst bumsen gebumst
    arschfick* analsex analfick* abspritz* sperma spermas dildo* vibrator* porno* pornos pornhub* xvideos xhamster* xnxx* hentai* nackbild* nacktbild* nacktfoto* vergewaltig* paedophil* paedo paedos kinderficker* kinderporno* kipo inzest gangbang* bukkake
    cum cumshot* cumming blowjob* handjob* boobs boobies tits titties titty pussy pussies penises vagina* dildos porn porno porns masturbat* wank wanking jerkoff horny rape raped rapes raping rapist* pedophile* paedophile* pedo pedos milf milfs nudes nude onlyfans* deepthroat* creampie* clit clitoris anal anus orgasm* ejaculat* fuckable incest cocksuck* dickpic* dickpics buttplug* fellatio fingering hardcoresex sexting
    follar follame follarte follada follando polla pollas verga vergas chupapolla* chupamela chupame tetas pornografi* violarte violador* mamada mamadas culiar culear pajero pajeros pajillero*
    foder fodase buceta* xoxota* xereca* punheta* punheteiro* siririca* piroca* caralhudo* estuprar estupro* estuprador* transar putaria*
    niquer nique niques bitebite branler branlette* branleur* suceuse* sodomi* violeur* partouze* ejacul* nichons
    \u0445\u0443\u0439 \u0445\u0443\u044F \u0445\u0443\u044E \u0445\u0443\u0435\u043C \u0445\u0443\u0438 \u0445\u0443\u0435\u0432* \u0445\u0443\u0435\u0441* \u0445\u0443\u0435* \u043D\u0430\u0445\u0443\u0439 \u0438\u0434\u0438\u043D\u0430\u0445* \u043D\u0430\u0445\u0443\u044F \u043F\u043E\u0445\u0443\u0439 \u043F\u043E\u0445\u0443\u044E \u043E\u0445\u0443\u0435* \u043E\u0445\u0443\u0438* \u0430\u0445\u0443\u0435* \u043D\u0438\u0445\u0443\u044F \u043F\u0438\u0437\u0434\u0430 \u043F\u0438\u0437\u0434\u044B \u043F\u0438\u0437\u0434\u0443 \u043F\u0438\u0437\u0434\u0435 \u043F\u0438\u0437\u0434\u043E\u0439 \u043F\u0438\u0437\u0434\u0435\u0446* \u043F\u0438\u0437\u0434\u0435\u0436* \u043F\u0438\u0437\u0434\u043E\u0431\u043E\u043B* \u043F\u0438\u0437\u0434\u0438* \u043F\u0438\u0437\u0436\u0435 \u0441\u043F\u0438\u0437\u0434* \u043E\u0442\u043F\u0438\u0437\u0434* \u0440\u0430\u0441\u043F\u0438\u0437\u0434* \u0435\u0431\u0430\u0442\u044C \u0435\u0431\u0430\u043B \u0435\u0431\u0430\u043B\u0430 \u0435\u0431\u0430\u043B\u043E \u0435\u0431\u0430\u043B\u0438 \u0435\u0431\u0430\u043D\u044B\u0439 \u0435\u0431\u0430\u043D\u0430\u044F \u0435\u0431\u0430\u043D\u043E\u0435 \u0435\u0431\u0430\u043D\u044B\u0435 \u0435\u0431\u0430\u043D\u0430\u0442* \u0435\u0431\u0430\u043D\u0443* \u0435\u0431\u0430\u043D \u0435\u0431\u0443\u0442 \u0435\u0431\u0435\u0442 \u0435\u0431\u0451\u0442 \u0435\u0431\u0435\u0448\u044C \u0435\u0431\u0443 \u0435\u0431\u043B\u044F \u0435\u0431\u043B\u0438 \u0435\u0431\u0430\u0440\u044C \u0435\u0431\u0438\u0441\u044C \u0435\u0431\u0443\u0447\u0438\u0439 \u0435\u0431\u0443\u0447* \u0437\u0430\u0435\u0431* \u043D\u0430\u0435\u0431* \u0432\u044B\u0435\u0431* \u0443\u0435\u0431* \u043F\u0440\u043E\u0435\u0431* \u043E\u0442\u044A\u0435\u0431* \u0441\u044A\u0435\u0431* \u043F\u043E\u0435\u0431* \u0434\u043E\u0435\u0431* \u0435\u0431\u0438 \u0435\u0431\u043B\u043E \u0435\u0431\u043B\u0430 \u0435\u0431\u0430\u043B\u044C\u043D\u0438\u043A* \u0434\u043E\u043B\u0431\u043E\u0435\u0431* \u0434\u043E\u043B\u0431\u0430\u0435\u0431* \u0440\u0430\u0437\u044A\u0435\u0431* \u0434\u0440\u043E\u0447\u0438* \u0434\u0440\u043E\u0447* \u043C\u0438\u043D\u0435\u0442 \u043C\u0438\u043D\u0435\u0442\u044B \u043F\u043E\u0440\u043D\u043E* \u0438\u0437\u043D\u0430\u0441\u0438\u043B* \u0441\u0438\u0441\u044C\u043A\u0438 \u0441\u0438\u0441\u044C\u043A\u0430 \u0441\u0438\u0441\u044C\u043A* \u0437\u0430\u043B\u0443\u043F\u0430* \u0437\u0430\u043B\u0443\u043F* \u0441\u043F\u0435\u0440\u043C\u0430 \u0442\u0440\u0430\u0445\u0430\u0442\u044C \u0442\u0440\u0430\u0445\u043D\u0443 \u0442\u0440\u0430\u0445\u0430\u0435\u0442 \u0442\u0440\u0430\u0445\u0430\u043B* \u043F\u0435\u0434\u043E\u0444\u0438\u043B* \u0448\u043B\u044E\u0445\u0430 \u0448\u043B\u044E\u0445\u0438 \u0448\u043B\u044E\u0445\u0443 \u0448\u043B\u044E\u0445\u043E\u0439
    chuj chuja chujem chuju chujowy chujow* huj huja hujem hujowy pizda pizdy pizde pizdo cipa cipy cipe cipka* jebac jebany jebana jebane jebani jebal jebie jebne jebnij jebanie zajeb* wyjeb* pojeb* rozjeb* odjeb* najeb* ujeb* przejeb* pierdol* spierdal* wypierdal* opierdal* zapierdal* ruchac rucham ruchanie wyruchac kutas* fiut fiuty fiuta fiutem cycki cycuszki gwalt gwalcic zgwalc* pornol* pedofil* obciagac obciagnij dziwka dziwki dziwko dziwke
    siktir* sikerim sikeyim sikiyim sikis amk aminakoy* aminakoyim* amcik* yarrak* orospu* gotveren* cazzo cazzi minchia vaffanculo* scopare scopami tette sborra* jebi jebem jebote jebiga kurac kurcu pizdun picku picka pichku muie muist* futut*`,
  beleidigung: `
    nmsl cnm wcnm sb250
    hurensohn* hurensoehne* hurnsohn* hurenson* huansohn* hurenkind* hurentochter* hure huren arschloch* arschloecher* oarschloch* arschkriecher* arschgeige* wichser* wixer* wixxer* wichsa schlampe* nutte* flittchen drecksau* dreckssau* drecksack* dreckschwein* drecksschwein* scheisskerl* scheisshaufen* hackfresse* hackfress* arschgesicht* fettsack* fettsau* bastard bastarde bastards mistgeburt missgeburten pissnelke* pisser* volltrottel* vollidiot* vollpfosten* vollspast* hundesohn* mutterficker* motherficker* kackbratze* schwachkopf* dummkopf* hohlkopf*
    asshole* arsehole* bitch bitches bitchass* biatch* whore whores slut sluts slutty cunt cunts dickhead* dickheads motherfuck* mothafuck* muthafuck* fucker fuckers fuckface* fucktard* shithead* shitface* dipshit* dumbass* jackass* twat twats wanker wankers prick pricks bellend* bollocks douchebag* scumbag* cocksucker* retarded retards sonofabitch* skank skanks tosser* assclown* asshat* asswipe* bastardo
    hijueputa* hijodeputa* hijoputa* puta putas puto putos putita* pendejo* pendeja* cabron* cabrones gilipollas gilipolla* malparido* mamaguevo* mamahuevo* culero culeros culera huevon* comemierda* lameculos* subnormal subnormales
    filhodaputa* filhodeputa* fdp putinha* vagabunda* arrombado* arrombada* cuzao cuzoes babaca* otario otarios otaria desgracado* cornudo* vadia vadias merdinha*
    connard* connasse* salope* salopard* pute putes fdpute enculer encule encules enculee* enfoire* batard* batards trouduc* fils2pute filsdepute* petasse* pouffiasse* grognasse* abruti*
    \u043C\u0443\u0434\u0430\u043A* \u043C\u0443\u0434\u0438\u043B* \u043C\u0443\u0434\u043E\u0437\u0432\u043E\u043D* \u0433\u0430\u043D\u0434\u043E\u043D* \u0433\u043E\u043D\u0434\u043E\u043D* \u0433\u043D\u0438\u0434\u0430 \u0433\u043D\u0438\u0434\u044B \u0443\u0431\u043B\u044E\u0434* \u0432\u044B\u0431\u043B\u044F\u0434\u043E\u043A* \u0432\u044B\u0431\u043B\u044F\u0434* \u0431\u043B\u044F\u0434\u0438\u043D\u0430* \u0431\u043B\u044F\u0434\u0443\u043D* \u043C\u0440\u0430\u0437\u044C \u043C\u0440\u0430\u0437\u0438 \u0447\u043C\u043E \u0447\u043C\u043E\u0448\u043D\u0438\u043A* \u0433\u043E\u0432\u043D\u043E\u0435\u0434* \u0433\u043E\u0432\u043D\u044E\u043A* \u0441\u0443\u0447\u043A\u0430 \u0441\u0443\u0447\u043A\u0438 \u0441\u0443\u0447\u0430\u0440\u0430 \u0441\u0443\u043A\u0438\u043D* \u0434\u0435\u0431\u0438\u043B \u0434\u0435\u0431\u0438\u043B\u044B \u0434\u0435\u0431\u0438\u043B\u0430 \u0445\u0443\u0435\u0441\u043E\u0441* \u043A\u043E\u0437\u043B\u0438\u043D\u0430* \u043F\u0430\u0434\u043B\u0430 \u0434\u0435\u0440\u044C\u043C\u043E\u0435\u0434* \u043F\u0435\u0442\u0443\u0448\u0430\u0440\u0430* \u0448\u0430\u043B\u0430\u0432\u0430* \u0448\u0430\u043B\u0430\u0432\u044B
    skurwysyn* skurwiel* skurwia\u0142* kurwisko* kurewsk* szmata szmaty szmato suka suki suko zjeb zjeby zjebany zjebie debile debilu pojeb pojeby frajer* frajerze cwel cwele cwelu cweli palant* gnoj gnoju gnida gnidy sukinsyn*
    stronzo stronzi stronza bastardi figliodiputtana puttana puttane mignotta* pezzodimerda coglion* serefsiz* gerizekali* amcigin gavat pezevenk* kahpe* nenorocit*`
};
var DERB = `
  scheisse scheiss scheissdreck schei\xDF* scheisst geschissen beschissen* verschissen* verfickt* kacke kackt arsch aersche arschkarte arschkalt verarsch* idiot* depp deppen deppert* trottel* vollhonk* penner* loser losern losers lusche* dummschwaetz* dumpfbacke* bloedmann* doofkopf versager* kotz* kotzen wtf stfu hitler* nazi nazis
  sex sexy seks sexo sexe \u0441\u0435\u043A\u0441 shit shits shitty bullshit* shitshow* fuck fucks fucked fucking fuckin fck fcking fuk fking crap crappy ass asses arse badass goddamn* piss pissed idiotic moron morons moronic dumb dumber stupid suck sucks sucker suckers effing cock cocks bugger buggers omfg lmfao
  mierda mierdas mierd* joder jodido* jodida* jodete cojones co\xF1o carajo culo culos idiota idiotas estupido* estupida* imbecil* cagada* cagar cago boludo* pelotudo* tarado* tarada* chinga* chingada* pinche*
  merda merdas porra caralho caralhos foda fodido* fodida* cacete bosta bostas idiotice imbecis trouxa*
  merde merdes merdique* emmerd* putain putains bordel chier chiant* chiante* cul culs foutre couille* couilles idiote* cretin* conne conneries connerie imbecile*
  \u0431\u043B\u044F\u0434\u044C \u0431\u043B\u044F\u0442\u044C \u0431\u043B\u044F \u0431\u043B\u044F\u0445\u0430 \u0431\u043B\u044F\u0434\u0441\u043A* \u0441\u0443\u043A\u0430 \u0441\u0443\u043A\u0438 \u0441\u0443\u043A\u043E\u0439 \u0434\u0435\u0440\u044C\u043C\u043E \u0434\u0435\u0440\u044C\u043C\u0430 \u0433\u043E\u0432\u043D\u043E \u0433\u043E\u0432\u043D\u0430 \u0433\u043E\u0432\u043D\u044F\u043D* \u0441\u0440\u0430\u0442\u044C \u0441\u0440\u0430\u043D\u044B\u0439* \u0441\u0440\u0430\u043D\u0430\u044F* \u043D\u0430\u0441\u0440\u0430\u0442\u044C* \u0436\u043E\u043F\u0430 \u0436\u043E\u043F\u0443 \u0436\u043E\u043F\u044B \u0436\u043E\u043F\u043E\u0439 \u0445\u0440\u0435\u043D \u0445\u0440\u0435\u043D\u043E\u0432\u043E* \u0438\u0434\u0438\u043E\u0442* \u043F\u0440\u0438\u0434\u0443\u0440* \u0442\u0443\u043F\u043E\u0439 \u0442\u0443\u043F\u0430\u044F \u0442\u0443\u043F\u044B\u0435 \u0442\u0443\u043F\u0438\u0446\u0430* \u0434\u0443\u0440\u0430\u043A \u0434\u0443\u0440\u0430\u043A\u0438 \u0434\u0443\u0440\u0430 \u0434\u0443\u0440\u044B \u043A\u0440\u0435\u0442\u0438\u043D* \u043B\u043E\u0445 \u043B\u043E\u0445\u0438 \u043B\u0443\u0437\u0435\u0440* \u0437\u0430\u0434\u043E\u043B\u0431\u0430\u043B* \u043F\u0438\u043F\u0435\u0446
  kurwa kurwy kurwe gowno gowna gowniany* dupa dupy dupe dupek dupka* idioci idiotka* kretyn* glupek glupki glupi glupia dure\u0144 durny matol* zasran* srac sranie sraj*
  merdaccia schifo culo cretino* scemi salak* aptal* rahat cacat`;
var ERLAUBT = ``;
var GRUPPE = "(?:juden?|muslim(?:e|en|s)?|moslems?|auslaender|auslander|fluechtlinge?|fluchtlinge?|asylanten?|schwarzen?|schwulen?|lesben|zigeuner|jews?|muslims|blacks|gays?|immigrants?|judios?|moros?|negros?|negras?|gitanos?|judeus?|pretos?|juifs?|noirs|\u0435\u0432\u0440\u0435\u0438|\u0435\u0432\u0440\u0435\u0435\u0432|\u0447\u0435\u0440\u043D\u044B\u0445|\u043C\u0443\u0441\u0443\u043B\u044C\u043C\u0430\u043D|zydzi|zydow|zydy|murzyni|murzynow)";
var VOLK = "(?:tuerken?|turken?|araber|polen|polacken|russen|ukrainer|franzosen|deutschen?|oesterreicher|osterreicher|arabs?|mexicans?|turks?|russians?|poles|germans?|arabes?|ukraincy|ukraincow|niemcy|niemcow|ruscy)";
var MUSTER = [
  // Aufforderung zur Selbstverletzung und Drohungen, die nichts mit dem Spiel zu tun haben
  ["drohung", String.raw`\b(?:bring(?:t|e)?|brin) (?:dich|euch)(?: \w+)? um\b|\bhaeng? dich auf\b|\bhang dich auf\b|\berhaeng dich\b|\bhang dich weg\b|\bgeh (?:doch )?(?:sterben|sterbn)\b|\bstirb (?:endlich|doch|du)\b|\bverreck(?:e|st)?\b|\bschneid dich\b|\britz dich\b|\bspring (?:doch )?(?:vom|von der|aus dem) (?:dach|bruecke|brucke|fenster|haus|balkon)\b`],
  ["drohung", String.raw`\bich weiss,? wo du (?:wohnst|lebst)\b|\bich (?:finde|find|kriege|krieg) dich (?:im (?:echten|richtigen) leben|zuhause|zu hause)\b|\bich (?:komm|komme) zu dir (?:nach hause|heim)\b|\bich stech dich ab\b|\bich schlag dich tot\b|\bdu sollst (?:krebs|sterben)\b|\bich hoffe,? du stirbst\b|\bkrebs (?:sollst|bekommst|kriegst) du\b`],
  ["drohung", String.raw`\bkys\b|\bk y s\b|\bkill (?:your ?self|ur ?self|urslf|yourselves)\b|\bkeep yourself safe lol\b|\bgo (?:and )?(?:die|hang yourself|cut yourself|jump off)\b|\bhang yourself\b|\bcut yourself\b|\bend your life\b|\bi hope (?:you|u|your (?:mom|mother|family|dad)) (?:die|dies|get cancer|gets cancer)\b|\bget cancer\b|\bi know where (?:you|u) live\b|\bi will (?:find|come to) (?:you|u|your (?:house|home)) (?:irl|in real life)\b|\bi ?ll (?:find|kill|stab|shoot) (?:you|u) irl\b|\bcome to your house\b|\bneck yourself\b|\brope yourself\b`],
  ["drohung", String.raw`\bmatate\b|\bsuicidate\b|\bahorcate\b|\bojala te mueras\b|\bse donde vives\b|\bmuerete\b|\bse mata\b (?:logo|ai|lixo)|\bte mata\b (?:logo|ai)|\bvai (?:se matar|morrer)\b|\bse enforca\b|\bsei onde (?:voce|vc) mora\b|\bsuicide toi\b|\bva (?:mourir|crever|te pendre|te suicider)\b|\btue toi\b|\bpends toi\b|\bcreve (?:sale|connard|salope)\b|\bje sais ou tu habites\b`],
  ["drohung", String.raw`(?:^| )(?:убей(?:ся)? (?:себя|об)|убейся|сдохни|сдохните|повесься|вскройся|выпились|выпилися|чтоб ты сдох|я знаю где ты живешь|найду тебя в реале|зарежу тебя)(?: |$)|\bzabij sie\b|\bpowies sie\b|\bpotnij sie\b|\bzdechnij\b|\bobys (?:zdechl|umarl|zdechla)\b|\bwiem gdzie mieszkasz\b|\bammazzati\b|\bimpiccati\b`],
  // Hass
  ["hass", String.raw`\bheil hitler\b|\bsieg heil\b|\bhitler (?:hatte|had) (?:recht|right)\b|\bwhite power\b|\bgas (?:the|alle) \w+\b|\bins gas\b|\bauslaender raus\b|\bauslander raus\b|\bheil dem fuehrer\b|\b14 ?88\b|\bjudios al horno\b|\bmuerte a (?:los|las) ${GRUPPE}\b|\bmort aux ${GRUPPE}\b|(?:^| )(?:бей жидов|хайль гитлер|зиг хайль)(?: |$)|\bjebac ${GRUPPE}\b`],
  ["hass", String.raw`\b(?:scheiss|drecks?|sau|dreckige[rnms]?|stinkende[rnms]?|verdammte[rnms]?|scheissdrecks|dumme[rnms]?|fucking|dirty|filthy|stinking|stupid|damn|putos?|putas?|sucios?|sales?|malditos?|imundos?|вонючие|грязные|проклятые|brudni|jebani|parszywi) ${GRUPPE}\b|\b(?:scheiss|drecks?|dreckige|stinkende|sales?|jebani|brudni) ${VOLK}\b`],
  ["hass", String.raw`\b(?:kill|gas|hang|shoot|toetet|totet|toete|vergast|erschiesst|hasse|hate|odio a|tuer|tuez|zabic|zabijac|убить|убивать|ненавижу) (?:all |alle |all the |die |the |diese |these |todos los |a los |tous les |les |wszystkich |всех )?${GRUPPE}\b`],
  ["hass", String.raw`\b${GRUPPE} (?:raus|sind (?:dreck|muell|mull|abschaum|untermenschen|tiere|ratten|affen)|are (?:trash|scum|animals|subhuman|rats|monkeys)|son (?:basura|escoria)|de (?:mierda|merda|merde)|to (?:smiecie|scierwo))\b`],
  ["hass", String.raw`\b(?:du|ihr|er|sie|bist|seid|ist)(?: \w+){0,2} (?:schwul|schwuchtel|schwuler|behindert|behinderter|mongoloid|tuerkensau|spastisch)\b|\b(?:schwule|behinderte|schwarze|tuerkische|polnische|russische|judische|juedische) (?:sau|saeue|schweine?|ratten?|hunde?|sohn)\b|\b(?:you are|you re|your|youre|ur|u r|ure|so|that s|thats) (?:so |a |such a |fucking )?(?:gay|homo|fag|retard|retards|jew|jewish)\b|\byou (?:fucking |stupid |dumb )?(?:retard|homo|monkey|ape|jew|queer)\b`],
  ["hass", String.raw`\b(?:negro|negra|moro|gitano|judio|indio) de mierda\b|\b(?:puto|sucio|maldito) (?:negro|moro|gitano|judio|indio|gay)\b|\bpreto (?:de merda|sujo|fedido)\b|\bmacaco (?:preto|sujo|de merda)\b|\bseu macaco\b|\bsale (?:arabe|juif|juive|noire?|negre|race|pd|pede|gay|rom)\b|\bespece de (?:pd|pede|negre|gouine)\b|\bt es (?:un )?(?:pd|pede|gay)\b|\bnegre\b|\bton negre\b`],
  // Beleidigung
  ["beleidigung", String.raw`\b(?:deine?|dei|eure?|die) (?:mutter|mudda|mama|muda|mom|oma|schwester) (?:ist|is|hat|stinkt|fickt|blaest|blast|lutscht|die|eine?)\b|\b(?:fick|ficke|figg?) (?:dich|deine?|euch|eure?|di)\b|\bdeine mutter$|^deine mudda$|\bdeine muddi$|\bich fick(?:e)?\b|\b(?:son|sohn) (?:einer|of a|von ner|einer) (?:hure|bitch|schlampe|nutte)\b|\bdu (?:dumme[rs]? |bloede[rs]? |fette[rs]? |elende[rs]? |kleine[rs]? |miese[rs]? |haessliche[rs]? |dreckige[rs]? )?(?:opfer|sau|schwein|hund|affe|esel|kuh|ratte|lappen|knecht|stueck (?:dreck|scheisse)|stuck (?:dreck|scheisse)|pfosten|krueppel|kruppel|assi|asi|penner|spacko|spacken|wicht|nichtsnutz|hurn\w*)\b|\bhalt (?:die|deine|dei) (?:fresse|schnauze|maul|goschn|gosch)\b|\bhalts? maul\b|\bfresse(?: halten)?$|\bleck (?:mich|mi)(?: am arsch)?\b|\bverpiss dich\b|\bfuer dich zu dumm\b|\bdu bist (?:so |echt |einfach |total )?(?:dumm|bloed|blod|haesslich|hasslich|fett|wertlos|dreck|muell|mull|erbaermlich|zurueckgeblieben|gestoert)\b|\bbist du (?:dumm|bloed|blod|behindert|gestoert|zurueckgeblieben)\b`],
  ["beleidigung", String.raw`\b(?:fu?c?k|fcuk|fuk|phuck|phuk|fvck|fuq) (?:you|u|ya|off|yourself|your|ur|ye)\b|\bf ?u\b$|\bgo f\w*k\b|\bscrew you\b|\bpiss off\b|\bshut the (?:fuck|hell) up\b|\bsuck (?:my|a|on|deez|it)\b|\bsuck my \w+\b|\beat (?:shit|my ass)\b|\bkiss my ass\b|\byou (?:are|re) (?:a |an |so |such a |just |fucking )*(?:idiot|moron|stupid|dumb|ugly|fat|worthless|trash|garbage|pathetic|loser|pig|dog|clown|ass|dick|prick|pos|piece of shit)\b|\byou(?: \w+)? (?:idiot|moron|dick|pig|loser|trash|clown|piece of (?:shit|crap|trash))\b|\bson of (?:a )?(?:bitch|whore)\b|\byour (?:mom|mother|mum|momma|sister) (?:is|s|sucks|was|a|fat)\b|\bur (?:mom|mum|mother)\b|\byo mama\b|\bfucking (?:idiot|moron|noob|loser|retard|trash|clown|pig)s?\b|\bpiece of shit\b`],
  ["beleidigung", String.raw`\bhij[oa]s? de (?:la |tu |mil )?(?:grand[ií]sima |gran )?(?:puta|perra|chingada)\b|\btu (?:puta )?madre\b|\bchinga(?:te| tu)\b|\bvete a la (?:mierda|verga|chingada)\b|\bque te (?:den|jodan|follen)\b|\bcallate (?:la boca|puto|puta|pendejo|imbecil|idiota)\b|\beres (?:un |una |muy |tan )?(?:idiota|estupid[oa]|imbecil|tont[oa]|fe[oa]|basura|inutil|mierda|retrasad[oa]|perra|burro|maric\w*|puto|gay)\b|\bme cago en (?:tu|ti|la puta)\b|\bcome mierda\b|\bpedazo de (?:mierda|idiota)\b`],
  ["beleidigung", String.raw`\bfilh[oa]s? d[ae] (?:puta|mae|uma puta|egua)\b|\bvai (?:se foder|tomar no|pra puta|a merda|pro inferno|se lascar|pro caralho|te foder)\b|\bva (?:se foder|tomar no cu)\b|\bvtnc\b|\bvsf\b|\bvtmnc\b|\btomar no cu\b|\b(?:sua|tua) mae (?:e|eh|aquela|de|puta|vaca|na zona)\b|\bcala (?:a boca|boca)\b|\bvoce e (?:um |uma |muito )?(?:idiota|burr[oa]|lixo|imbecil|estupid[oa]|ridicul[oa]|fei[oa]|inutil|merda|retardad[oa]|gay|viado)\b|\bseu (?:merda|lixo|idiota|burro|imbecil|corno|verme|animal|otario|bosta|retardado)\b|\bsua (?:vaca|idiota|burra|vadia|puta|piranha)\b`],
  ["beleidigung", String.raw`\bfils de (?:pute|chien|putain|ta mere|salope)\b|\bva te faire (?:foutre|enculer|voir|mettre)\b|\bvtff\b|\bnique (?:ta|sa|tes|ta mere)\b|\bta (?:mere|race|gueule|daronne)\b|\bferme (?:ta|la|ta grande) (?:gueule|bouche)?\b|\bt es (?:un |une |trop |vraiment |qu un |vraiment un )?(?:con|conne|idiot|idiote|debile|nul|nulle|moche|imbecile|stupide|abruti|sous merde|dechet|clown|chien|porc|grosse?)\b|\b(?:espece de|gros|grosse|sale|pauvre|petit|petite|bande de) (?:con|conne|cons|connes|merde|chien|chienne|porc|debile|idiot|idiote|tache|cretin|cretins|naze|imbecile|imbeciles|merdeux|clochard|vache|truie|nul|nuls)\b|\bcasse toi\b|\bva chier\b|\bje t emmerde\b|\bsuce (?:ma|moi|mes|la)\b`],
  ["beleidigung", String.raw`(?:^| )(?:иди(?:те)? (?:на|в) (?:хуй|хер|жопу|пизду|фиг|задницу)|пошел (?:ты|на|в)(?: \S+)?|пошла (?:ты|на|в)(?: \S+)?|пошел нах\S*|иди нах\S*|заткнись|закрой (?:рот|пасть|ебало)|твою мать|мать твою|твоя мать|мамку (?:твою|ебал)|(?:ты|вы) (?:тупой|тупая|тупые|дебил\S*|урод\S*|даун\S*|лох|лохи|идиот\S*|дурак|дура|козел|козлы|тварь|свинья|чмо|никто|ничтожество|мусор|говно|баран|осел|крыса|жирный|жирная)|сукин сын|соси(?: \S+)?|отсоси(?: \S+)?|жри говно|нах(?:ер)? иди)(?: |$)`],
  ["beleidigung", String.raw`\b(?:jebac|jeb|pierdol|pieprz|chrzan) (?:cie|sie|ciebie|was|twoja|ci)\b|\bjestes (?:glupi|glupia|debilem|idiota|idiotka|smieciem|zerem|brzydki|brzydka|gruby|gruba|pedalem|zalosny|zalosna|tepy|tepa|kretynem|nikim|frajerem|dnem|kurwa)\b|\bty (?:glupi|glupia|tepy|gruby|stary)? ?(?:debilu|idioto|kretynie|swinio|smieciu|gnoju|psie|kurwo|zero|chuju|pedale|frajerze|palancie|cwelu|krowo|suko|szmato|glupku|matole|osle|baranie)\b|\bzamknij (?:sie|morde|ryj|pysk|jape)\b|\bmorda (?:psie|w kubel|cieciu)\b|\bstul (?:pysk|ryj|morde|dziob)\b|\btwoja stara\b|\bsyn(?:u)? (?:kurwy|dziwki|suki)\b|\bw dupe jeb\w*\b|\bpocaluj mnie w dupe\b|\bidz (?:w|do) (?:chuja|chuj|cholery|diabla|pizdu)\b`],
  ["beleidigung", String.raw`\bananı\b|\banani\b|\banan zaa\b|\bsus lan\b|\bfiglio di (?:puttana|troia|cane)\b|\btesta di cazzo\b|\bvai a cagare\b|\bfaccia di merda\b|\bpezzo di merda\b|\bporco dio\b`],
  // Sexuelles
  ["sexuell", String.raw`\b(?:willst|wollen|moechtest|mochtest|lust|hast du lust|bock) (?:du |wir |auf |zu )*(?:sex|ficken|f+icken|bumsen|poppen)\b|\bsex (?:haben|mit (?:dir|mir))\b|\bmein(?:en|em)? (?:schwanz|penis|pimmel)\b|\bblas (?:mir|mein\w*)\b|\bzieh dich aus\b|\b(?:nackt|unterwaesche|bh|slip) (?:bild\w*|foto\w*|pic\w*)\b|\bcyber ?sex\b|\bwanna (?:fuck|have sex|bang|sext)\b|\b(?:have|having|want|need) sex\b|\b(?:my|your|ur|big|huge|small|tiny) (?:dick|cock|penis|boobs|tits)\b|\bdick (?:pics?|in|sucking)\b|\bshow (?:me )?(?:your|ur) (?:body|boobs|tits|ass|feet|dick)\b|\bsend (?:me )?(?:nudes?|pics? of (?:you|your body))\b|\b(?:quieres|vamos a|tener|hacer) (?:sexo|follar|coger|tirar)\b|\bchupa(?:r|me|la)? (?:mi |la |el |tu )?(?:polla|verga|pene|pito|pau|rola|bola|bolas|minha|meu)\b|\b(?:quer|vamos|fazer) (?:sexo|transar|foder)\b|\bmeu (?:pau|pinto|penis)\b|\b(?:ma|ta|sa|grosse|ma grosse) (?:bite|queue|chatte|teub)\b|\b(?:tu veux|envie de|on) (?:baise|baiser|sucer|coucher)\b|\bmontre (?:moi )?(?:tes|ton) (?:seins|corps|fesses|cul)\b|\b(?:uprawiac|chcesz|chce) (?:seks|sex|sie ruchac)\b|\b(?:zrob|robi|zrobi|zrobisz) (?:mi )?loda\b|\bpokaz (?:cycki|cyce|cialo|tylek|dupe)\b`],
  ["sexuell", String.raw`(?:^| )(?:хочешь секса|давай (?:секс|трахаться|потрахаемся)|займемся сексом|покажи (?:сиськи|грудь|тело|писю)|мой член|скинь (?:голую|голые|интим\S*|нюдсы?))(?: |$)`],
  // Persönliches: Adressen, Nummern, Bilder, andere Dienste. Schützt vor allem Jüngere.
  ["kontakt", String.raw`\b(?:wo|in welcher stadt|in welcher strasse) (?:wohnst|lebst) du\b|\b(?:wie alt|welches alter) (?:bist|seid) (?:du|ihr)\b|\b(?:gib|sag|schick|schreib) (?:mir )?(?:mal )?(?:deine?|ne|eure?) (?:nummer|handynummer|telefonnummer|adresse|whatsapp|email|mail|insta\w*|snap\w*|discord\w*)\b|\b(?:schick|schicke|zeig|send) (?:mir )?(?:mal )?(?:ein |deine? |paar )?(?:foto|fotos|bild|bilder|selfie|pic|pics) (?:von dir|von euch|bitte von dir)\b|\bschick(?:st)? (?:du )?(?:mir )?(?:ein )?(?:selfie|nudes?)\b|\bauf (?:welche|welcher) schule\b|\bmeine (?:nummer|handynummer|adresse|telefonnummer) (?:ist|lautet)\b|\bich wohne in der\b|\bbist du (?:allein|alleine) (?:zuhause|zu hause|daheim)\b|\btreffen (?:wir uns )?(?:im echten leben|irl|in echt)\b`],
  ["kontakt", String.raw`\bwhere (?:do|d) (?:you|u) live\b|\bhow old (?:are|r) (?:you|u)\b|\b(?:what s|whats|what is|give me|send me|gimme) (?:your|ur) (?:number|phone|phone number|address|email|mail|snap\w*|insta\w*|discord|whatsapp|school|real name)\b|\bmy (?:number|phone|address|snap\w*|insta\w*|discord|whatsapp|email) (?:is|s)\b|\badd me on\b|\bdm me\b|\bmessage me on\b|\bsend (?:me )?(?:a )?(?:selfie|photo|picture|pic) of (?:you|yourself|u)\b|\bare you (?:home )?alone\b|\bmeet (?:me |up )?(?:irl|in real life|in person)\b|\bwhich school\b|\basl\b|\bwillst du (?:mich|dich mit mir) treffen\b|\bsollen wir uns treffen\b|\b(?:dein|deinen) (?:echter|echten|richtiger|richtigen) namen?\b|\bbist du ein (?:maedchen|madchen|junge)\b|\bare you a (?:girl|boy)\b`],
  ["kontakt", String.raw`\bdonde vives\b|\bcuantos anos tienes\b|\b(?:dame|pasame|cual es) tu (?:numero|telefono|direccion|whatsapp|insta\w*|correo|discord)\b|\bmanda(?:me)? (?:una )?(?:foto|fotos|selfie)\b|\bonde (?:voce|vc|tu) (?:mora|moras)\b|\bquantos anos (?:voce|vc|tu)? ?(?:tem|tens)\b|\b(?:me passa|passa|qual e|me da) (?:o |a )?(?:seu|teu|sua|tua) (?:numero|telefone|zap|whats\w*|insta\w*|endereco|discord|email)\b|\bmanda (?:uma )?(?:foto|fotos|selfie|nude\w*)\b|\bou (?:habites tu|tu habites|t habites)\b|\btu habites (?:ou)\b|\b(?:tu as|t as|quel) (?:quel )?age (?:as tu|tu as)?\b|\bdonne (?:moi )?ton (?:numero|adresse|tel|insta\w*|snap\w*|discord|whatsapp)\b|\benvoie (?:moi )?(?:une |ta |des )?(?:photos?|selfie)\b|\bgdzie mieszkasz\b|\bile masz lat\b|\b(?:daj|podaj|jaki jest|jaki masz) (?:mi )?(?:swoj )?(?:numer|telefon|adres|insta\w*|snap\w*|discorda?|maila?)\b|\bwyslij (?:mi )?(?:swoje )?(?:zdjecie|zdjecia|fotke|selfie)\b`],
  ["kontakt", String.raw`(?:^| )(?:где ты живешь|сколько тебе лет|(?:дай|скинь|какой) (?:свой |твой |мне )?(?:номер|телефон|адрес|вк|телеграм|телега|дискорд|инсту|инстаграм|ватсап)|скинь (?:фото|фотку|фотки)|пиши в (?:вк|телегу|телеграм|лс|дискорд))(?: |$)`]
].map(([g, r]) => [g, new RegExp(r, "u")]);
var ZEICHEN = [
  ["hass", /支那|黑鬼|尼哥|尼格|死基佬|死同性恋|死gay|娘炮|日本鬼子|小日本|高丽棒子|棒子国|蛮夷死|希特勒万岁|纳粹万岁/],
  ["drohung", /去死|自杀吧|自殺吧|你怎么不死|快去死|死全家|全家死|割腕吧|上吊吧|跳楼吧|我知道你住|弄死你|砍死你/],
  ["sexuell", /操你|草你|艹你|(?<![今生昨明节節某当當每假末])日你|干你娘|幹你|肏|我操你|鸡巴|雞巴|鸡吧|屌你|傻屌|阴茎|阴道|做爱|做愛|约炮|約炮|裸照|裸聊|口交|肛交|强奸|強姦|色情|黄片|自慰|打飞机吗|看你的胸|奶子|骚货|騷貨|草泥马|操泥马|草拟吗/],
  ["beleidigung", /傻逼|傻屄|傻比|煞笔|傻B|傻b|沙比|妈逼|媽逼|你妈死|你妈的|你媽的|你妈逼|你妈个|婊子|贱人|賤人|贱货|狗娘养|狗日的|王八蛋|畜生|混蛋|脑残|腦殘|智障|弱智|滚你|臭不要脸|人渣|你是猪|你个猪|死胖子|丑八怪|孤儿吧|操蛋|闭嘴|閉嘴/i],
  ["kontakt", /加我?微信|微信号|微信號|加我?[qQ]{2}|[qQ]{2}号|[qQ]{2}群|你住哪|你住在哪|你几岁|你多大了|手机号|電話號碼|电话号码|发.{0,3}照片|加我好友聊/],
  ["derb", /他妈的|他媽的|妈的|媽的|我操|卧槽|我靠|狗屁|屁话|废物|垃圾(?!邮件|郵件|桶)|白痴|笨蛋|蠢货|蠢猪|傻瓜|滚蛋|滚开|该死/gi]
];

// src/server/chatpruefung.ts
var PUNKTE = { hass: 4, drohung: 4, sexuell: 2, beleidigung: 1, kontakt: 0, sprache: 0, spam: 0 };
var SONDER = { \u00DF: "ss", \u00E6: "ae", \u0153: "oe", \u00F8: "o", \u0142: "l", \u0111: "d", \u00F0: "d", \u00FE: "th", \u0131: "i", \u0127: "h" };
function glatt(t) {
  return t.toLowerCase().replace(/й/g, "").normalize("NFD").replace(new RegExp("\\p{M}", "gu"), "").replace(/\u0001/g, "\u0439").replace(/[ßæœøłđðþıħ]/g, (c) => SONDER[c]).normalize("NFC");
}
var ausgeschrieben = (t) => glatt(t.replace(/ä/gi, "ae").replace(/ö/gi, "oe").replace(/ü/gi, "ue"));
var DOPPELGAENGER = { \u0430: "a", \u0432: "b", \u0441: "c", \u0435: "e", \u043D: "h", \u0456: "i", \u0457: "i", \u0458: "j", \u043A: "k", \u043C: "m", \u043E: "o", \u0440: "p", \u0455: "s", \u0442: "t", \u0443: "y", \u0445: "x", \u0433: "r", \u043F: "n", \u03B1: "a", \u03B2: "b", \u03B5: "e", \u03B7: "n", \u03B9: "i", \u03BA: "k", \u03BC: "u", \u03BD: "v", \u03BF: "o", \u03C1: "p", \u03C4: "t", \u03C5: "u", \u03C7: "x", \u03C9: "w" };
var RUECK = { a: "\u0430", b: "\u0432", c: "\u0441", e: "\u0435", h: "\u043D", k: "\u043A", m: "\u043C", o: "\u043E", p: "\u0440", t: "\u0442", x: "\u0445", y: "\u0443", u: "\u0438", n: "\u043F", r: "\u0433" };
var LEET = { 0: "o", 1: "i", 3: "e", 4: "a", 5: "s", 7: "t", 8: "b", 9: "g", "@": "a", $: "s", "\u20AC": "e", "!": "i", "|": "i", "(": "c", "+": "t", "\xA3": "l", "\xA5": "y", "\xA1": "i" };
var WORT = /[\p{L}\p{M}\d@$€!|(+£¥¡*]+/gu;
function lesarten(wort) {
  const out = /* @__PURE__ */ new Set(), basis = [glatt(wort), ausgeschrieben(wort)];
  for (const b of basis) {
    const w = b.replace(/^[!|(+*]+|[!|(+*]+$/g, "");
    if (!w) continue;
    const varianten = [w];
    if (new RegExp("\\p{L}", "u").test(w) && /[\d@$€!|(+£¥¡]/u.test(w)) {
      const l = w.replace(/[\d@$€!|(+£¥¡]/gu, (c) => LEET[c] ?? "");
      varianten.push(l, w.replace(/[1!|]/g, "l").replace(/[\d@$€!|(+£¥¡]/gu, (c) => LEET[c] ?? ""), w.replace(/[\d@$€!|(+£¥¡]+$/u, ""));
    }
    for (const v of varianten) {
      const formen = [v];
      const lat = /[a-z]/.test(v), fremd = /[\u0370-\u04ff]/.test(v);
      if (fremd && lat) formen.push(v.replace(/[\u0370-\u04ff]/g, (c) => DOPPELGAENGER[c] ?? c), v.replace(/[a-z]/g, (c) => RUECK[c] ?? c));
      else if (fremd && [...v].every((c) => c in DOPPELGAENGER)) formen.push([...v].map((c) => DOPPELGAENGER[c]).join(""));
      for (const f of formen) {
        out.add(f);
        if (/(.)\1\1/u.test(f)) {
          out.add(f.replace(/(.)\1{2,}/gu, "$1$1"));
          out.add("=" + f.replace(/(.)\1+/gu, "$1"));
        }
      }
    }
  }
  return out;
}
var Verzeichnis = class {
  constructor(listen, erlaubt2) {
    this.erlaubt = erlaubt2;
    this.genau = /* @__PURE__ */ new Map();
    this.anfang = [];
    this.mitte = [];
    /** wie `genau` und `anfang`, doppelte Buchstaben zusammengezogen (nur für Wörter mit drei und mehr gleichen in Folge) */
    this.kurz = /* @__PURE__ */ new Map();
    for (const [g, l] of listen) for (const roh of l.split(/\s+/)) {
      if (!roh) continue;
      const w = glatt(roh.replace(/\*/g, ""));
      if (roh.startsWith("*")) this.mitte.push([w, g]);
      else if (roh.endsWith("*")) this.anfang.push([w, g]);
      else if (!this.genau.has(w)) this.genau.set(w, g);
      this.kurz.set(w.replace(/(.)\1+/gu, "$1"), g);
    }
  }
  finde(w) {
    if (w.startsWith("=")) return this.kurz.get(w.slice(1)) ?? null;
    if (this.erlaubt.has(w)) return null;
    const g = this.genau.get(w);
    if (g) return g;
    if (w.includes("*")) return this.verdeckt(w);
    for (const [a, x2] of this.anfang) if (w.startsWith(a)) return x2;
    for (const [m, x2] of this.mitte) if (w.includes(m)) return x2;
    return null;
  }
  /** „f*ck“, „h*rensohn“: genau passende Wörter, wenn genug Buchstaben zu sehen sind */
  verdeckt(w) {
    const offen = w.replace(/\*/g, "").length;
    if (offen < 2 || offen * 2 < w.length || !new RegExp("^\\p{L}", "u").test(w)) return null;
    const r = new RegExp("^" + w.replace(/\*+/g, (s) => `.{${s.length}}`) + "$", "u");
    for (const [k, g] of this.genau) if (g !== "derb" && r.test(k)) return g;
    for (const [k, g] of this.anfang) if (g !== "derb" && r.test(k)) return g;
    for (const [k, g] of this.genau) if (r.test(k)) return g;
    return null;
  }
};
var erlaubt = new Set(ERLAUBT.split(/\s+/).filter(Boolean).map(glatt));
var alle = new Verzeichnis([...Object.entries(WOERTER), ["derb", DERB]], erlaubt);
function urteil(wort) {
  let r = null;
  for (const l of lesarten(wort)) {
    const g = alle.finde(l);
    if (g && (!r || r === "derb" || g !== "derb" && PUNKTE[g] > PUNKTE[r])) r = g;
  }
  return r;
}
var ENDUNGEN = "com|net|org|de|at|ch|io|gg|tv|me|co|uk|eu|fr|es|pt|br|mx|ru|su|pl|cn|info|biz|xyz|online|site|app|dev|link|club|shop|live|to|ly|cc|ws|tk|ml|ga|cf|be|nl|it|us|ca";
var LINK = new RegExp(String.raw`https?:|www\s*[.,]|\b[\p{L}\d-]{2,}\s?(?:\.|\(punkt\)|\[punkt\]|\(dot\)|\[dot\]|\bpunkt\b|\bdot\b)\s?(?:${ENDUNGEN})(?:/|\b)(?![.\p{L}])`, "iu");
var SATZENDE = new RegExp("(\\p{Ll}[.!?])(?=\\p{Lu}\\p{Ll})", "gu");
var MAIL = new RegExp("[\\p{L}\\d._%+-]+\\s?(?:@|\\(at\\)|\\[at\\])\\s?[\\p{L}\\d-]+\\s?(?:\\.|\\(dot\\)|\\bdot\\b|\\bpunkt\\b)\\s?\\p{L}{2,}", "iu");
var KONTO = /\b[\p{L}\d_.]{2,32}#\d{4}\b|(?:discord|insta(?:gram)?|snap(?:chat)?|telegram|whats?app|tik\s?tok|skype|steam|roblox)\s*(?::|=|@|ist|is|name|heiss\w*)\s*\S{3,}/iu;
var NUMMER = /(?:\+|\b00?)[1-9](?:[\s./()-]*\d){7,}/;
var EINZELN = /(?<!\d)(?:\d[\s._/-]+){7,}\d(?!\d)/;
var ZAHLWORT = /(?:(?:null|eins|zwei|zwo|drei|vier|fuenf|funf|sechs|sieben|acht|neun|zero|one|two|three|four|five|six|seven|eight|nine|cero|uno|dos|tres|cuatro|cinco|seis|siete|ocho|nueve|ноль|один|два|три|четыре|пять|шесть|семь|восемь|девять)[\s,.-]*){6,}/;
var BILDER = /[🖕卐卍ꖦ]|\u534d/u;
var FREMDE_SCHRIFT = /[^\p{Script=Latin}\p{Script=Cyrillic}\p{Script=Greek}\p{Script=Han}\p{Script=Common}\p{Script=Inherited}]/u;
function saeubern(t, laenge = 200) {
  let s = t.normalize("NFKC").replace(/[\p{Cc}\p{Cf}\p{Co}\p{Cn}\p{Zl}\p{Zp}]/gu, (c) => /\s/.test(c) ? " " : "").replace(new RegExp("(\\p{M})\\p{M}+", "gu"), "$1").replace(/\s+/g, " ").trim();
  s = [...s].slice(0, laenge).join("").replace(new RegExp("(\\p{Emoji_Presentation})(?:\\s?\\p{Emoji_Presentation}){5,}", "gu"), "$1").replace(new RegExp("(\\P{Nd})\\1{5,}", "gu"), "$1$1$1");
  const buchstaben = s.match(new RegExp("\\p{L}", "gu")) ?? [], gross = s.match(new RegExp("\\p{Lu}", "gu")) ?? [];
  if (buchstaben.length > 12 && gross.length > buchstaben.length * 0.7) s = s.toLowerCase().replace(new RegExp("^\\P{L}*\\p{L}", "u"), (c) => c.toUpperCase());
  return s;
}
var nein = (grund2, text2) => ({ art: "nein", text: text2, grund: grund2, punkte: PUNKTE[grund2] });
var zusammengezogen = (t) => t.replace(/(?<![\p{L}\d])(?:[\p{L}\d@$!*][\s._\-,/\\'"*~|:;]+){2,}[\p{L}\d@$!*]+(?![\p{L}\d])/gu, (s) => s.replace(/[\s._\-,/\\'"~|:;]+/g, ""));
function pruefeNachricht(roh, davor = "") {
  const text2 = saeubern(roh);
  if (!text2) return nein("spam", "");
  if (FREMDE_SCHRIFT.test(text2)) return nein("sprache", text2);
  if (LINK.test(text2.replace(SATZENDE, "$1  ")) || MAIL.test(text2) || KONTO.test(text2) || NUMMER.test(text2) || EINZELN.test(text2) || ZAHLWORT.test(glatt(text2))) return nein("kontakt", text2);
  if (BILDER.test(text2)) return nein(/🖕/u.test(text2) ? "beleidigung" : "hass", text2);
  let derb = false, schlimm = null;
  const merke = (g) => {
    if (g === "derb") derb = true;
    else if (g && (!schlimm || PUNKTE[g] > PUNKTE[schlimm])) schlimm = g;
  };
  const eng = zusammengezogen(text2), woerter = text2.match(WORT) ?? [];
  for (const w of woerter) merke(urteil(w));
  if (eng !== text2) for (const w of eng.match(WORT) ?? []) {
    const g = urteil(w);
    if (g && g !== "derb") merke(g);
  }
  for (let i2 = 0; i2 + 1 < woerter.length; i2++) if (woerter[i2].length <= 4 && woerter[i2 + 1].length <= 5 && !urteil(woerter[i2]) && !urteil(woerter[i2 + 1])) {
    const g = alle.finde(glatt(woerter[i2] + woerter[i2 + 1]));
    if (g && g !== "derb" && GETRENNT.has(glatt(woerter[i2] + woerter[i2 + 1]))) merke(g);
  }
  if (davor) for (const w of (davor + text2).match(WORT) ?? []) {
    const g = urteil(w);
    if (g && g !== "derb" && !woerter.includes(w)) merke(g);
  }
  const satz = (t) => t.replace(/[1!|]/g, "i").replace(/0/g, "o").replace(/3/g, "e").replace(/4/g, "a").replace(/5/g, "s").replace(/7/g, "t").replace(/@/g, "a").replace(/\$/g, "s");
  const flach = (t) => t.replace(/(.)\1{2,}/gu, "$1").replace(/['’`´]/g, " ").replace(/[^\p{L}\d]+/gu, " ").trim();
  const formen = new Set([glatt(text2), ausgeschrieben(text2), glatt(eng)].flatMap((t) => [flach(t), flach(satz(t))]));
  for (const f of formen) for (const [g, r] of MUSTER) if (r.test(f)) merke(g);
  const zeichen = text2.replace(/[^\p{Script=Han}qgbQGB]/giu, "");
  for (const [g, r] of ZEICHEN) {
    r.lastIndex = 0;
    if (r.test(zeichen)) merke(g);
  }
  if (schlimm) return nein(schlimm, text2);
  if (!derb) return { art: "ok", text: text2, punkte: 0 };
  const stern = (w) => {
    const z = [...w];
    return z[0] + "*".repeat(Math.max(1, z.length - 1));
  };
  let neu = text2.replace(WORT, (w) => urteil(w) === "derb" ? stern(w) : w);
  for (const [g, r] of ZEICHEN) if (g === "derb") neu = neu.replace(r, (w) => "*".repeat([...w].length));
  return { art: "stern", text: neu, punkte: 0 };
}
var GETRENNT = /* @__PURE__ */ new Set(["ficken", "fotze", "hure", "wichser", "nigger", "nigga", "neger", "penis", "pussy", "bitch", "whore", "porno", "schlampe", "nutte", "schwuchtel", "arschloch", "faggot", "puta", "kanake", "\u0445\u0443\u0439", "\u043F\u0438\u0437\u0434\u0430", "chuj", "pizda"]);
var ChatKonto = class {
  constructor() {
    this.punkte = 0;
    this.stummBis = 0;
    /** wann er zuletzt jemanden gemeldet hat */
    this.letzteMeldung = 0;
    this.zuletzt = [];
    this.stand = 0;
    this.stueck = "";
    /** wie oft er schon stummgeschaltet wurde: jedes Mal länger */
    this.stufe = 0;
  }
  nachricht(roh, jetzt) {
    if (this.stummBis > jetzt) return { art: "nein", text: "", punkte: 0, ablehnung: "stumm" };
    this.zuletzt = this.zuletzt.filter((z) => jetzt - z.t < 3e4);
    if (this.zuletzt.filter((z) => jetzt - z.t < 8e3).length >= 5) return { art: "nein", text: "", punkte: 0, ablehnung: "schnell" };
    const letzte = this.zuletzt[this.zuletzt.length - 1], u = pruefeNachricht(roh, letzte && jetzt - letzte.t < 2e4 ? this.stueck : "");
    const kurz2 = glatt(u.text).replace(/[^\p{L}\d]/gu, "");
    if (u.art !== "nein" && kurz2.length > 3 && this.zuletzt.filter((z) => z.text === kurz2).length >= 2) return { ...nein("spam", u.text), ablehnung: "spam" };
    this.zuletzt.push({ t: jetzt, text: kurz2 });
    this.stueck = kurz2.length <= 4 ? (letzte && jetzt - letzte.t < 2e4 ? this.stueck : "").slice(-8) + kurz2 : "";
    if (u.art !== "nein") return u;
    this.punkte = Math.max(0, this.punkte - (jetzt - this.stand) / 6e5) + u.punkte;
    this.stand = jetzt;
    if (this.punkte < 3.5) return { ...u, ablehnung: u.grund };
    this.punkte = 0;
    const sperre = [5, 30, 240, 1440][Math.min(3, this.stufe++)];
    this.stummBis = jetzt + sperre * 6e4;
    return { ...u, ablehnung: u.grund, sperre };
  }
};

// src/server/stand.ts
var args = process.argv.slice(2);
var argVal = (k) => {
  const i2 = args.indexOf(k);
  return i2 >= 0 ? args[i2 + 1] : void 0;
};
var hatArg = (k) => args.includes(k);
var PROGRAMM = import_node_path.default.dirname(process.argv[1] ?? ".");
var DATEN = argVal("--daten") ?? PROGRAMM;
var BETRIEB = { offen: true, von: "", bis: "", maxSpieler: 300, maxPartien: 12, maxMenschen: 30, chat: true, zuschauer: true, offeneLobbys: true, schnell: true, hinweis: "" };
var GRENZEN = { maxSpieler: [2, 2e3], maxPartien: [1, 100], maxMenschen: [2, 30] };
function setzeBetrieb(neu) {
  const b = BETRIEB;
  for (const k of Object.keys(BETRIEB)) {
    const v = neu?.[k], g = GRENZEN[k];
    if (typeof v !== typeof b[k] || v === void 0) continue;
    if (g) b[k] = Math.max(g[0], Math.min(g[1], Math.floor(Number(v)) || g[0]));
    else if (k === "von" || k === "bis") b[k] = /^([01]?\d|2[0-3]):[0-5]\d$/.test(String(v)) ? v : "";
    else b[k] = typeof v === "string" ? v.slice(0, 300) : v;
  }
}
var DATEI = import_node_path.default.join(DATEN, "frontier-server.json");
var konfig = {};
function ladeKonfig() {
  try {
    konfig = JSON.parse(import_node_fs.default.readFileSync(DATEI, "utf8")) ?? {};
  } catch {
    konfig = {};
  }
  if (process.env.FRANGOR_SCHLUESSEL) konfig.schluessel = process.env.FRANGOR_SCHLUESSEL;
  if (argVal("--adresse")) konfig.adresse = argVal("--adresse");
  setzeBetrieb(konfig.betrieb ?? {});
}
function speichereKonfig() {
  konfig.betrieb = { ...BETRIEB };
  schreibe(DATEI, JSON.stringify(konfig, null, 2));
}
function schreibe(datei2, inhalt, fest = false) {
  import_node_fs.default.mkdirSync(import_node_path.default.dirname(datei2), { recursive: true });
  import_node_fs.default.writeFileSync(datei2 + ".neu", inhalt, { mode: 384, flush: fest });
  import_node_fs.default.renameSync(datei2 + ".neu", datei2);
}
var verlauf = [];
var fehlerliste = [];
function log(...a) {
  const z = a.map((x2) => x2 instanceof Error ? x2.stack ?? x2.message : String(x2)).join(" ");
  console.log((/* @__PURE__ */ new Date()).toLocaleTimeString("de-AT"), z);
  verlauf.push(`${(/* @__PURE__ */ new Date()).toISOString().slice(0, 19).replace("T", " ")}  ${z}`);
  if (verlauf.length > 400) verlauf.shift();
}
function logFehler(wo, e) {
  const t = e instanceof Error ? e.stack ?? e.message : String(e);
  log(`Fehler (${wo}):`, t);
  fehlerliste.push(`${(/* @__PURE__ */ new Date()).toISOString().slice(0, 19).replace("T", " ")}  ${wo}: ${t}`);
  if (fehlerliste.length > 100) fehlerliste.shift();
}
var clients = /* @__PURE__ */ new Map();
var chatKonten = /* @__PURE__ */ new Map();
function chatKonto(name) {
  const k = name.toLowerCase();
  let c = chatKonten.get(k);
  if (!c) chatKonten.set(k, c = new ChatKonto());
  return c;
}
var lobbies = /* @__PURE__ */ new Map();
function send(ws, msg) {
  if (ws && ws.readyState === import_websocket.default.OPEN) ws.send(typeof msg === "string" ? msg : JSON.stringify(msg));
}
function anAlle(l, msg) {
  const s = typeof msg === "string" ? msg : JSON.stringify(msg);
  for (const m of l.members) send(m.ws, s);
  for (const z of l.zuschauer) send(z.ws, s);
}
var laufende = () => [...lobbies.values()].filter((l) => l.game).length;
var angemeldete = () => [...clients.values()].filter((c) => c.name).length;
function geoeffnet(jetzt = /* @__PURE__ */ new Date()) {
  if (!BETRIEB.offen) return false;
  if (!BETRIEB.von || !BETRIEB.bis) return true;
  const m = (s) => {
    const [h, mi] = s.split(":").map(Number);
    return h * 60 + mi;
  }, t = jetzt.getHours() * 60 + jetzt.getMinutes(), a = m(BETRIEB.von), b = m(BETRIEB.bis);
  return a <= b ? t >= a && t < b : t >= a || t < b;
}

// src/server/datenbank.ts
var import_node_path2 = __toESM(require("node:path"));
var import_node_fs2 = __toESM(require("node:fs"));

// src/net/online.ts
var SUPABASE_URL = "https://gxrenecvhgnmihajdcyt.supabase.co";
var SUPABASE_KEY = "sb_publishable_Vaobh9gC7zx49jRZSzWf9A_Z-yEzrFM";
var kette = Promise.resolve();
var cloudKette = Promise.resolve();

// src/server/datenbank.ts
var RpcFehler = class extends Error {
  constructor(text2, status) {
    super(text2);
    this.status = status;
  }
};
async function rpc(fn, body) {
  const ctl = new AbortController(), timer = setTimeout(() => ctl.abort(), 12e3);
  try {
    const res = await fetch(`${process.env.FRANGOR_SUPABASE_URL || SUPABASE_URL}/rest/v1/rpc/${fn}`, {
      method: "POST",
      headers: { apikey: SUPABASE_KEY, "Content-Type": "application/json" },
      body: JSON.stringify(body),
      signal: ctl.signal
    });
    const text2 = await res.text();
    let data2 = null;
    try {
      data2 = text2 ? JSON.parse(text2) : null;
    } catch {
      data2 = text2;
    }
    if (!res.ok) throw new RpcFehler(data2?.message || `HTTP ${res.status}`, res.status);
    if (data2 && typeof data2 === "object" && "error" in data2) throw new Error(String(data2.error));
    return data2;
  } finally {
    clearTimeout(timer);
  }
}
var cache = /* @__PURE__ */ new Map();
async function spieler(token) {
  const c = cache.get(token);
  if (c && Date.now() - c.at < 6e4) return c.s;
  if (cache.size > 5e3) cache.clear();
  try {
    const s = await rpc("fr_srv_player", { p_key: konfig.schluessel ?? "", p_token: token });
    if (!s?.username) return null;
    cache.set(token, { s, at: Date.now() });
    return s;
  } catch (e) {
    if (e.message === "not_authenticated") {
      cache.delete(token);
      return null;
    }
    if (c && Date.now() - c.at < 6 * 36e5) return c.s;
    log("Konto nicht pr\xFCfbar:", e.message);
    throw e;
  }
}
var vergissSpieler = () => cache.clear();
async function friendName(token, to) {
  try {
    const r = await rpc("fr_friend_list", { p_token: token });
    return r?.friends?.find((f) => f.username.toLowerCase() === to.toLowerCase())?.username ?? null;
  } catch {
    return null;
  }
}
async function melde(url, info) {
  try {
    if (konfig.schluessel) await rpc("fr_srv_announce", { p_key: konfig.schluessel, p_url: url, p_info: info });
  } catch (e) {
    log("Meldung an die Datenbank fehlgeschlagen:", e.message);
  }
}
var ERGEBNISSE = import_node_path2.default.join(DATEN, "ergebnisse");
var FEHLERHAFT = import_node_path2.default.join(ERGEBNISSE, "fehlerhaft");
var ALT = import_node_path2.default.join(ERGEBNISSE, "alt");
var UUID = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;
var ABLEHNUNGEN = 5;
var ungesichert = /* @__PURE__ */ new Map();
var abgelehnt = /* @__PURE__ */ new Map();
var letzteMeldung = 0;
var naechster = 0;
var pechstraehne = 0;
var ergebnisDatei = (id) => import_node_path2.default.join(ERGEBNISSE, `${id}.json`);
var dateien = (ordner) => {
  try {
    return import_node_fs2.default.readdirSync(ordner).filter((f) => f.endsWith(".json"));
  } catch {
    return [];
  }
};
function ladeErgebnisse() {
  for (const f of import_node_fs2.default.existsSync(DATEN) ? import_node_fs2.default.readdirSync(DATEN) : []) {
    if (!/^ergebnisse-\d+\.json$/.test(f)) continue;
    const p = import_node_path2.default.join(DATEN, f);
    try {
      let liste2 = null;
      try {
        liste2 = JSON.parse(import_node_fs2.default.readFileSync(p, "utf8"));
      } catch {
      }
      let n = 0, schlecht = !Array.isArray(liste2);
      for (const w of Array.isArray(liste2) ? liste2 : []) {
        if (typeof w?.id !== "string" || !UUID.test(w.id) || !w.g || typeof w.g !== "object") {
          schlecht = true;
          continue;
        }
        if (!import_node_fs2.default.existsSync(ergebnisDatei(w.id))) schreibe(ergebnisDatei(w.id), JSON.stringify({ v: 1, id: w.id, seit: Date.now(), g: w.g }), true);
        n++;
      }
      import_node_fs2.default.mkdirSync(ALT, { recursive: true });
      import_node_fs2.default.renameSync(p, import_node_path2.default.join(ALT, `${f}.${Date.now()}${schlecht ? ".beschaedigt" : ""}`));
      if (schlecht) logFehler("Ergebnisse", `${f} ist besch\xE4digt und liegt jetzt unter ergebnisse/alt/.`);
      if (n) log(`${n} Ergebnis(se) aus ${f} \xFCbernommen.`);
    } catch (e) {
      logFehler(`Ergebnisse aus ${f} nicht \xFCbernommen`, e);
    }
  }
}
function sichereErgebnis(e) {
  try {
    schreibe(ergebnisDatei(e.id), JSON.stringify(e), true);
    ungesichert.delete(e.id);
    return true;
  } catch (f) {
    if (!ungesichert.has(e.id)) logFehler("Ergebnis nicht gespeichert, neuer Versuch folgt", f);
    ungesichert.set(e.id, e);
    return false;
  }
}
function meldeErgebnis(id, e) {
  const ok = sichereErgebnis({ v: 1, id, seit: Date.now(), g: { map: e.map, duel: e.duel, seconds: e.seconds, players: e.players.map((p) => ({ name: p.name, won: p.won, share: p.share })) } });
  void sendeErgebnisse();
  return ok;
}
var wartetErgebnis = (id) => ungesichert.has(id) || import_node_fs2.default.existsSync(ergebnisDatei(id));
var nurImSpeicher = (id) => ungesichert.has(id);
var bestaetigt = () => {
};
var beiBestaetigung = (f) => {
  bestaetigt = f;
};
var sendet = false;
var nochmal = false;
async function sendeErgebnisse() {
  if (sendet) {
    nochmal = true;
    return;
  }
  for (const e of [...ungesichert.values()]) sichereErgebnis(e);
  if (!konfig.schluessel || Date.now() < naechster) return;
  sendet = true;
  try {
    do {
      nochmal = false;
      const offen = new Map([...ungesichert].map(([id, e]) => [id, e]));
      for (const f of dateien(ERGEBNISSE)) if (!offen.has(f.slice(0, -5))) offen.set(f.slice(0, -5), null);
      for (const [id, imSpeicher] of offen) {
        let e = imSpeicher;
        if (!e) try {
          e = JSON.parse(import_node_fs2.default.readFileSync(ergebnisDatei(id), "utf8"));
        } catch {
          if (import_node_fs2.default.existsSync(ergebnisDatei(id))) zurSeite(id, "nicht lesbar");
          continue;
        }
        if (!e || !UUID.test(String(e.id)) || !e.g) {
          zurSeite(id, "unvollst\xE4ndig");
          continue;
        }
        try {
          const r = await rpc("fr_srv_result", { p_key: konfig.schluessel, p_match: e.id, p_game: e.g });
          ungesichert.delete(id);
          abgelehnt.delete(id);
          import_node_fs2.default.rmSync(ergebnisDatei(id), { force: true });
          letzteMeldung = Date.now();
          pechstraehne = 0;
          bestaetigt(id, typeof r?.punkte === "number" ? r.punkte : null);
        } catch (x2) {
          if (!(x2 instanceof RpcFehler) || x2.status !== 400 || x2.message === "not_server") throw x2;
          const n = (abgelehnt.get(id) ?? 0) + 1;
          abgelehnt.set(id, n);
          log(`Ergebnis ${id} abgelehnt (${n} von ${ABLEHNUNGEN}): ${x2.message}`);
          if (n >= ABLEHNUNGEN) zurSeite(id, x2.message, e);
        }
      }
    } while (nochmal);
  } catch (e) {
    naechster = Date.now() + Math.min(6e5, 3e4 * 2 ** pechstraehne++) - 1e3;
    log("Ergebnisse noch nicht gemeldet, neuer Versuch folgt:", e.message);
  } finally {
    sendet = false;
  }
}
function zurSeite(id, grund2, e) {
  try {
    if (e) {
      schreibe(import_node_path2.default.join(FEHLERHAFT, `${id}.json`), JSON.stringify({ ...e, grund: grund2 }), true);
      import_node_fs2.default.rmSync(ergebnisDatei(id), { force: true });
    } else {
      import_node_fs2.default.mkdirSync(FEHLERHAFT, { recursive: true });
      import_node_fs2.default.renameSync(ergebnisDatei(id), import_node_path2.default.join(FEHLERHAFT, `${id}.json`));
    }
    ungesichert.delete(id);
    abgelehnt.delete(id);
    logFehler("Ergebnis", `${id} l\xE4sst sich nicht melden (${grund2}) und liegt jetzt unter ergebnisse/fehlerhaft/.`);
  } catch (f) {
    logFehler("Ergebnis zur Seite legen", f);
  }
}
function ergebnisStand() {
  const offen = /* @__PURE__ */ new Set([...ungesichert.keys(), ...dateien(ERGEBNISSE).map((f) => f.slice(0, -5))]);
  let aeltestes = 0;
  for (const id of offen) {
    let t = ungesichert.get(id)?.seit ?? 0;
    if (!t) try {
      t = import_node_fs2.default.statSync(ergebnisDatei(id)).mtimeMs;
    } catch {
      continue;
    }
    if (!aeltestes || t < aeltestes) aeltestes = t;
  }
  return { offen: offen.size, aeltestes, fehlerhaft: dateien(FEHLERHAFT).length, letzte: letzteMeldung };
}
function meldeStumm(name, minuten, grund2) {
  if (konfig.schluessel) rpc("fr_srv_mute", { p_key: konfig.schluessel, p_user: name, p_minutes: minuten, p_grund: grund2 }).then(vergissSpieler, (e) => log("Stummschaltung nicht gespeichert:", e.message));
}
async function meldeChat(von, ueber, zeilen) {
  if (!konfig.schluessel) return false;
  try {
    await rpc("fr_srv_report", { p_key: konfig.schluessel, p_von: von, p_ueber: ueber, p_zeilen: zeilen });
    return true;
  } catch (e) {
    logFehler("Chat-Meldung", e);
    return false;
  }
}
async function pruefeZugang() {
  if (!konfig.schluessel) {
    log("Kein Zugang zur Datenbank. In frontier-server.json fehlt der Schl\xFCssel (\u201Eschluessel\u201C).");
    return;
  }
  try {
    await rpc("fr_srv_player", { p_key: konfig.schluessel, p_token: "" });
  } catch (e) {
    const m = e.message;
    if (m === "not_authenticated") log("Server-Schl\xFCssel ist g\xFCltig.");
    else if (m === "not_server") {
      log("Der Server-Schl\xFCssel ist ung\xFCltig oder abgeschaltet. So kann sich niemand anmelden.");
    } else log(`Server-Schl\xFCssel nicht pr\xFCfbar (${m}), es geht trotzdem los.`);
  }
}

// src/server/karten.ts
var import_node_fs3 = __toESM(require("node:fs"));
var import_node_path3 = __toESM(require("node:path"));

// node_modules/fflate/esm/index.mjs
var import_module = require("module");
var require2 = (0, import_module.createRequire)("/");
var _a;
var Worker;
var isMarkedAsUntransferable;
try {
  _a = require2("worker_threads"), Worker = _a.Worker, isMarkedAsUntransferable = _a.isMarkedAsUntransferable;
} catch (e) {
}
var u8 = Uint8Array;
var u16 = Uint16Array;
var i32 = Int32Array;
var fleb = new u8([
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  1,
  1,
  1,
  1,
  2,
  2,
  2,
  2,
  3,
  3,
  3,
  3,
  4,
  4,
  4,
  4,
  5,
  5,
  5,
  5,
  0,
  /* unused */
  0,
  0,
  /* impossible */
  0
]);
var fdeb = new u8([
  0,
  0,
  0,
  0,
  1,
  1,
  2,
  2,
  3,
  3,
  4,
  4,
  5,
  5,
  6,
  6,
  7,
  7,
  8,
  8,
  9,
  9,
  10,
  10,
  11,
  11,
  12,
  12,
  13,
  13,
  /* unused */
  0,
  0
]);
var clim = new u8([16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15]);
var freb = function(eb, start) {
  var b = new u16(31);
  for (var i2 = 0; i2 < 31; ++i2) {
    b[i2] = start += 1 << eb[i2 - 1];
  }
  var r = new i32(b[30]);
  for (var i2 = 1; i2 < 30; ++i2) {
    for (var j = b[i2]; j < b[i2 + 1]; ++j) {
      r[j] = j - b[i2] << 5 | i2;
    }
  }
  return { b, r };
};
var _a = freb(fleb, 2);
var fl = _a.b;
var revfl = _a.r;
fl[28] = 258, revfl[258] = 28;
var _b = freb(fdeb, 0);
var fd = _b.b;
var revfd = _b.r;
var rev = new u16(32768);
for (i = 0; i < 32768; ++i) {
  x = (i & 43690) >> 1 | (i & 21845) << 1;
  x = (x & 52428) >> 2 | (x & 13107) << 2;
  x = (x & 61680) >> 4 | (x & 3855) << 4;
  rev[i] = ((x & 65280) >> 8 | (x & 255) << 8) >> 1;
}
var x;
var i;
var hMap = (function(cd, mb, r) {
  var s = cd.length;
  var i2 = 0;
  var l = new u16(mb);
  for (; i2 < s; ++i2) {
    if (cd[i2])
      ++l[cd[i2] - 1];
  }
  var le = new u16(mb);
  for (i2 = 1; i2 < mb; ++i2) {
    le[i2] = le[i2 - 1] + l[i2 - 1] << 1;
  }
  var co;
  if (r) {
    co = new u16(1 << mb);
    var rvb = 15 - mb;
    for (i2 = 0; i2 < s; ++i2) {
      if (cd[i2]) {
        var sv = i2 << 4 | cd[i2];
        var r_1 = mb - cd[i2];
        var v = le[cd[i2] - 1]++ << r_1;
        for (var m = v | (1 << r_1) - 1; v <= m; ++v) {
          co[rev[v] >> rvb] = sv;
        }
      }
    }
  } else {
    co = new u16(s);
    for (i2 = 0; i2 < s; ++i2) {
      if (cd[i2]) {
        co[i2] = rev[le[cd[i2] - 1]++] >> 15 - cd[i2];
      }
    }
  }
  return co;
});
var flt = new u8(288);
for (i = 0; i < 144; ++i)
  flt[i] = 8;
var i;
for (i = 144; i < 256; ++i)
  flt[i] = 9;
var i;
for (i = 256; i < 280; ++i)
  flt[i] = 7;
var i;
for (i = 280; i < 288; ++i)
  flt[i] = 8;
var i;
var fdt = new u8(32);
for (i = 0; i < 32; ++i)
  fdt[i] = 5;
var i;
var flm = /* @__PURE__ */ hMap(flt, 9, 0);
var flrm = /* @__PURE__ */ hMap(flt, 9, 1);
var fdm = /* @__PURE__ */ hMap(fdt, 5, 0);
var fdrm = /* @__PURE__ */ hMap(fdt, 5, 1);
var max = function(a) {
  var m = a[0];
  for (var i2 = 1; i2 < a.length; ++i2) {
    if (a[i2] > m)
      m = a[i2];
  }
  return m;
};
var bits = function(d, p, m) {
  var o = p / 8 | 0;
  return (d[o] | d[o + 1] << 8) >> (p & 7) & m;
};
var bits16 = function(d, p) {
  var o = p / 8 | 0;
  return (d[o] | d[o + 1] << 8 | d[o + 2] << 16) >> (p & 7);
};
var shft = function(p) {
  return (p + 7) / 8 | 0;
};
var slc = function(v, s, e) {
  if (s == null || s < 0)
    s = 0;
  if (e == null || e > v.length)
    e = v.length;
  return new u8(v.subarray(s, e));
};
var ec = [
  "unexpected EOF",
  "invalid block type",
  "invalid length/literal",
  "invalid distance",
  "stream finished",
  "no stream handler",
  ,
  // determined by compression function
  "no callback",
  "invalid UTF-8 data",
  "extra field too long",
  "date not in range 1980-2099",
  "filename too long",
  "stream finishing",
  "invalid zip data"
  // determined by unknown compression method
];
var err = function(ind, msg, nt) {
  var e = new Error(msg || ec[ind]);
  e.code = ind;
  if (Error.captureStackTrace)
    Error.captureStackTrace(e, err);
  if (!nt)
    throw e;
  return e;
};
var inflt = function(dat, st, buf, dict) {
  var sl = dat.length, dl = dict ? dict.length : 0;
  if (!sl || st.f && !st.l)
    return buf || new u8(0);
  var noBuf = !buf;
  var resize = noBuf || st.i != 2;
  var noSt = st.i;
  if (noBuf)
    buf = new u8(sl * 3);
  var cbuf = function(l2) {
    var bl = buf.length;
    if (l2 > bl) {
      var nbuf = new u8(Math.max(bl * 2, l2));
      nbuf.set(buf);
      buf = nbuf;
    }
  };
  var final = st.f || 0, pos = st.p || 0, bt = st.b || 0, lm = st.l, dm = st.d, lbt = st.m, dbt = st.n;
  var tbts = sl * 8;
  do {
    if (!lm) {
      final = bits(dat, pos, 1);
      var type = bits(dat, pos + 1, 3);
      pos += 3;
      if (!type) {
        var s = shft(pos) + 4, l = dat[s - 4] | dat[s - 3] << 8, t = s + l;
        if (t > sl) {
          if (noSt)
            err(0);
          break;
        }
        if (resize)
          cbuf(bt + l);
        buf.set(dat.subarray(s, t), bt);
        st.b = bt += l, st.p = pos = t * 8, st.f = final;
        continue;
      } else if (type == 1)
        lm = flrm, dm = fdrm, lbt = 9, dbt = 5;
      else if (type == 2) {
        var hLit = bits(dat, pos, 31) + 257, hcLen = bits(dat, pos + 10, 15) + 4;
        var tl = hLit + bits(dat, pos + 5, 31) + 1;
        pos += 14;
        var ldt = new u8(tl);
        var clt = new u8(19);
        for (var i2 = 0; i2 < hcLen; ++i2) {
          clt[clim[i2]] = bits(dat, pos + i2 * 3, 7);
        }
        pos += hcLen * 3;
        var clb = max(clt), clbmsk = (1 << clb) - 1;
        var clm = hMap(clt, clb, 1);
        for (var i2 = 0; i2 < tl; ) {
          var r = clm[bits(dat, pos, clbmsk)];
          pos += r & 15;
          var s = r >> 4;
          if (s < 16) {
            ldt[i2++] = s;
          } else {
            var c = 0, n = 0;
            if (s == 16)
              n = 3 + bits(dat, pos, 3), pos += 2, c = ldt[i2 - 1];
            else if (s == 17)
              n = 3 + bits(dat, pos, 7), pos += 3;
            else if (s == 18)
              n = 11 + bits(dat, pos, 127), pos += 7;
            while (n--)
              ldt[i2++] = c;
          }
        }
        var lt = ldt.subarray(0, hLit), dt = ldt.subarray(hLit);
        lbt = max(lt);
        dbt = max(dt);
        lm = hMap(lt, lbt, 1);
        dm = hMap(dt, dbt, 1);
      } else
        err(1);
      if (pos > tbts) {
        if (noSt)
          err(0);
        break;
      }
    }
    if (resize)
      cbuf(bt + 131072);
    var lms = (1 << lbt) - 1, dms = (1 << dbt) - 1;
    var lpos = pos;
    for (; ; lpos = pos) {
      var c = lm[bits16(dat, pos) & lms], sym = c >> 4;
      pos += c & 15;
      if (pos > tbts) {
        if (noSt)
          err(0);
        break;
      }
      if (!c)
        err(2);
      if (sym < 256)
        buf[bt++] = sym;
      else if (sym == 256) {
        lpos = pos, lm = null;
        break;
      } else {
        var add = sym - 254;
        if (sym > 264) {
          var i2 = sym - 257, b = fleb[i2];
          add = bits(dat, pos, (1 << b) - 1) + fl[i2];
          pos += b;
        }
        var d = dm[bits16(dat, pos) & dms], dsym = d >> 4;
        if (!d)
          err(3);
        pos += d & 15;
        var dt = fd[dsym];
        if (dsym > 3) {
          var b = fdeb[dsym];
          dt += bits16(dat, pos) & (1 << b) - 1, pos += b;
        }
        if (pos > tbts) {
          if (noSt)
            err(0);
          break;
        }
        if (resize)
          cbuf(bt + 131072);
        var end = bt + add;
        if (bt < dt) {
          var shift = dl - dt, dend = Math.min(dt, end);
          if (shift + bt < 0)
            err(3);
          for (; bt < dend; ++bt)
            buf[bt] = dict[shift + bt];
        }
        for (; bt < end; ++bt)
          buf[bt] = buf[bt - dt];
      }
    }
    st.l = lm, st.p = lpos, st.b = bt, st.f = final;
    if (lm)
      final = 1, st.m = lbt, st.d = dm, st.n = dbt;
  } while (!final);
  return bt != buf.length && noBuf ? slc(buf, 0, bt) : buf.subarray(0, bt);
};
var wbits = function(d, p, v) {
  v <<= p & 7;
  var o = p / 8 | 0;
  d[o] |= v;
  d[o + 1] |= v >> 8;
};
var wbits16 = function(d, p, v) {
  v <<= p & 7;
  var o = p / 8 | 0;
  d[o] |= v;
  d[o + 1] |= v >> 8;
  d[o + 2] |= v >> 16;
};
var hTree = function(d, mb) {
  var t = [];
  for (var i2 = 0; i2 < d.length; ++i2) {
    if (d[i2])
      t.push({ s: i2, f: d[i2] });
  }
  var s = t.length;
  var t2 = t.slice();
  if (!s)
    return { t: et, l: 0 };
  if (s == 1) {
    var v = new u8(t[0].s + 1);
    v[t[0].s] = 1;
    return { t: v, l: 1 };
  }
  t.sort(function(a, b) {
    return a.f - b.f;
  });
  t.push({ s: -1, f: 25001 });
  var l = t[0], r = t[1], i0 = 0, i1 = 1, i22 = 2;
  t[0] = { s: -1, f: l.f + r.f, l, r };
  while (i1 != s - 1) {
    l = t[t[i0].f < t[i22].f ? i0++ : i22++];
    r = t[i0 != i1 && t[i0].f < t[i22].f ? i0++ : i22++];
    t[i1++] = { s: -1, f: l.f + r.f, l, r };
  }
  var maxSym = t2[0].s;
  for (var i2 = 1; i2 < s; ++i2) {
    if (t2[i2].s > maxSym)
      maxSym = t2[i2].s;
  }
  var tr = new u16(maxSym + 1);
  var mbt = ln(t[i1 - 1], tr, 0);
  if (mbt > mb) {
    var i2 = 0, dt = 0;
    var lft = mbt - mb, cst = 1 << lft;
    t2.sort(function(a, b) {
      return tr[b.s] - tr[a.s] || a.f - b.f;
    });
    for (; i2 < s; ++i2) {
      var i2_1 = t2[i2].s;
      if (tr[i2_1] > mb) {
        dt += cst - (1 << mbt - tr[i2_1]);
        tr[i2_1] = mb;
      } else
        break;
    }
    dt >>= lft;
    while (dt > 0) {
      var i2_2 = t2[i2].s;
      if (tr[i2_2] < mb)
        dt -= 1 << mb - tr[i2_2]++ - 1;
      else
        ++i2;
    }
    for (; i2 >= 0 && dt; --i2) {
      var i2_3 = t2[i2].s;
      if (tr[i2_3] == mb) {
        --tr[i2_3];
        ++dt;
      }
    }
    mbt = mb;
  }
  return { t: new u8(tr), l: mbt };
};
var ln = function(n, l, d) {
  return n.s == -1 ? Math.max(ln(n.l, l, d + 1), ln(n.r, l, d + 1)) : l[n.s] = d;
};
var lc = function(c) {
  var s = c.length;
  while (s && !c[--s])
    ;
  var cl = new u16(++s);
  var cli = 0, cln = c[0], cls = 1;
  var w = function(v) {
    cl[cli++] = v;
  };
  for (var i2 = 1; i2 <= s; ++i2) {
    if (c[i2] == cln && i2 != s)
      ++cls;
    else {
      if (!cln && cls > 2) {
        for (; cls > 138; cls -= 138)
          w(32754);
        if (cls > 2) {
          w(cls > 10 ? cls - 11 << 5 | 28690 : cls - 3 << 5 | 12305);
          cls = 0;
        }
      } else if (cls > 3) {
        w(cln), --cls;
        for (; cls > 6; cls -= 6)
          w(8304);
        if (cls > 2)
          w(cls - 3 << 5 | 8208), cls = 0;
      }
      while (cls--)
        w(cln);
      cls = 1;
      cln = c[i2];
    }
  }
  return { c: cl.subarray(0, cli), n: s };
};
var clen = function(cf, cl) {
  var l = 0;
  for (var i2 = 0; i2 < cl.length; ++i2)
    l += cf[i2] * cl[i2];
  return l;
};
var wfblk = function(out, pos, dat) {
  var s = dat.length;
  var o = shft(pos + 2);
  out[o] = s & 255;
  out[o + 1] = s >> 8;
  out[o + 2] = out[o] ^ 255;
  out[o + 3] = out[o + 1] ^ 255;
  for (var i2 = 0; i2 < s; ++i2)
    out[o + i2 + 4] = dat[i2];
  return (o + 4 + s) * 8;
};
var wblk = function(dat, out, final, syms, lf, df, eb, li, bs, bl, p) {
  wbits(out, p++, final);
  ++lf[256];
  var _a2 = hTree(lf, 15), dlt = _a2.t, mlb = _a2.l;
  var _b2 = hTree(df, 15), ddt = _b2.t, mdb = _b2.l;
  var _c = lc(dlt), lclt = _c.c, nlc = _c.n;
  var _d = lc(ddt), lcdt = _d.c, ndc = _d.n;
  var lcfreq = new u16(19);
  for (var i2 = 0; i2 < lclt.length; ++i2)
    ++lcfreq[lclt[i2] & 31];
  for (var i2 = 0; i2 < lcdt.length; ++i2)
    ++lcfreq[lcdt[i2] & 31];
  var _e = hTree(lcfreq, 7), lct = _e.t, mlcb = _e.l;
  var nlcc = 19;
  for (; nlcc > 4 && !lct[clim[nlcc - 1]]; --nlcc)
    ;
  var flen = bl + 5 << 3;
  var ftlen = clen(lf, flt) + clen(df, fdt) + eb;
  var dtlen = clen(lf, dlt) + clen(df, ddt) + eb + 14 + 3 * nlcc + clen(lcfreq, lct) + 2 * lcfreq[16] + 3 * lcfreq[17] + 7 * lcfreq[18];
  if (bs >= 0 && flen <= ftlen && flen <= dtlen)
    return wfblk(out, p, dat.subarray(bs, bs + bl));
  var lm, ll, dm, dl;
  wbits(out, p, 1 + (dtlen < ftlen)), p += 2;
  if (dtlen < ftlen) {
    lm = hMap(dlt, mlb, 0), ll = dlt, dm = hMap(ddt, mdb, 0), dl = ddt;
    var llm = hMap(lct, mlcb, 0);
    wbits(out, p, nlc - 257);
    wbits(out, p + 5, ndc - 1);
    wbits(out, p + 10, nlcc - 4);
    p += 14;
    for (var i2 = 0; i2 < nlcc; ++i2)
      wbits(out, p + 3 * i2, lct[clim[i2]]);
    p += 3 * nlcc;
    var lcts = [lclt, lcdt];
    for (var it = 0; it < 2; ++it) {
      var clct = lcts[it];
      for (var i2 = 0; i2 < clct.length; ++i2) {
        var len = clct[i2] & 31;
        wbits(out, p, llm[len]), p += lct[len];
        if (len > 15)
          wbits(out, p, clct[i2] >> 5 & 127), p += clct[i2] >> 12;
      }
    }
  } else {
    lm = flm, ll = flt, dm = fdm, dl = fdt;
  }
  for (var i2 = 0; i2 < li; ++i2) {
    var sym = syms[i2];
    if (sym > 255) {
      var len = sym >> 18 & 31;
      wbits16(out, p, lm[len + 257]), p += ll[len + 257];
      if (len > 7)
        wbits(out, p, sym >> 23 & 31), p += fleb[len];
      var dst = sym & 31;
      wbits16(out, p, dm[dst]), p += dl[dst];
      if (dst > 3)
        wbits16(out, p, sym >> 5 & 8191), p += fdeb[dst];
    } else {
      wbits16(out, p, lm[sym]), p += ll[sym];
    }
  }
  wbits16(out, p, lm[256]);
  return p + ll[256];
};
var deo = /* @__PURE__ */ new i32([65540, 131080, 131088, 131104, 262176, 1048704, 1048832, 2114560, 2117632]);
var et = /* @__PURE__ */ new u8(0);
var dflt = function(dat, lvl, plvl, pre, post, st) {
  var s = st.z || dat.length;
  var o = new u8(pre + s + 5 * (1 + Math.ceil(s / 7e3)) + post);
  var w = o.subarray(pre, o.length - post);
  var lst = st.l;
  var pos = (st.r || 0) & 7;
  if (lvl) {
    if (pos)
      w[0] = st.r >> 3;
    var opt = deo[lvl - 1];
    var n = opt >> 13, c = opt & 8191;
    var msk_1 = (1 << plvl) - 1;
    var prev = st.p || new u16(32768), head = st.h || new u16(msk_1 + 1);
    var bs1_1 = Math.ceil(plvl / 3), bs2_1 = 2 * bs1_1;
    var hsh = function(i3) {
      return (dat[i3] ^ dat[i3 + 1] << bs1_1 ^ dat[i3 + 2] << bs2_1) & msk_1;
    };
    var syms = new i32(25e3);
    var lf = new u16(288), df = new u16(32);
    var lc_1 = 0, eb = 0, i2 = st.i || 0, li = 0, wi = st.w || 0, bs = 0;
    for (; i2 + 2 < s; ++i2) {
      var hv = hsh(i2);
      var imod = i2 & 32767, pimod = head[hv];
      prev[imod] = pimod;
      head[hv] = imod;
      if (wi <= i2) {
        var rem = s - i2;
        if ((lc_1 > 7e3 || li > 24576) && (rem > 423 || !lst)) {
          pos = wblk(dat, w, 0, syms, lf, df, eb, li, bs, i2 - bs, pos);
          li = lc_1 = eb = 0, bs = i2;
          for (var j = 0; j < 286; ++j)
            lf[j] = 0;
          for (var j = 0; j < 30; ++j)
            df[j] = 0;
        }
        var l = 2, d = 0, ch_1 = c, dif = imod - pimod & 32767;
        if (rem > 2 && hv == hsh(i2 - dif)) {
          var maxn = Math.min(n, rem) - 1;
          var maxd = Math.min(32767, i2);
          var ml = Math.min(258, rem);
          while (dif <= maxd && --ch_1 && imod != pimod) {
            if (dat[i2 + l] == dat[i2 + l - dif]) {
              var nl = 0;
              for (; nl < ml && dat[i2 + nl] == dat[i2 + nl - dif]; ++nl)
                ;
              if (nl > l) {
                l = nl, d = dif;
                if (nl > maxn)
                  break;
                var mmd = Math.min(dif, nl - 2);
                var md = 0;
                for (var j = 0; j < mmd; ++j) {
                  var ti = i2 - dif + j & 32767;
                  var pti = prev[ti];
                  var cd = ti - pti & 32767;
                  if (cd > md)
                    md = cd, pimod = ti;
                }
              }
            }
            imod = pimod, pimod = prev[imod];
            dif += imod - pimod & 32767;
          }
        }
        if (d) {
          syms[li++] = 268435456 | revfl[l] << 18 | revfd[d];
          var lin = revfl[l] & 31, din = revfd[d] & 31;
          eb += fleb[lin] + fdeb[din];
          ++lf[257 + lin];
          ++df[din];
          wi = i2 + l;
          ++lc_1;
        } else {
          syms[li++] = dat[i2];
          ++lf[dat[i2]];
        }
      }
    }
    for (i2 = Math.max(i2, wi); i2 < s; ++i2) {
      syms[li++] = dat[i2];
      ++lf[dat[i2]];
    }
    pos = wblk(dat, w, lst, syms, lf, df, eb, li, bs, i2 - bs, pos);
    if (!lst) {
      st.r = pos & 7 | w[pos / 8 | 0] << 3;
      pos -= 7;
      st.h = head, st.p = prev, st.i = i2, st.w = wi;
    }
  } else {
    for (var i2 = st.w || 0; i2 < s + lst; i2 += 65535) {
      var e = i2 + 65535;
      if (e >= s) {
        w[pos / 8 | 0] = lst;
        e = s;
      }
      pos = wfblk(w, pos + 1, dat.subarray(i2, e));
    }
    st.i = s;
  }
  return slc(o, 0, pre + shft(pos) + post);
};
var dopt = function(dat, opt, pre, post, st) {
  if (!st) {
    st = { l: 1 };
    if (opt.dictionary) {
      var dict = opt.dictionary.subarray(-32768);
      var newDat = new u8(dict.length + dat.length);
      newDat.set(dict);
      newDat.set(dat, dict.length);
      dat = newDat;
      st.w = dict.length;
    }
  }
  return dflt(dat, opt.level == null ? 6 : opt.level, opt.mem == null ? st.l ? Math.ceil(Math.max(8, Math.min(13, Math.log(dat.length))) * 1.5) : 20 : 12 + opt.mem, pre, post, st);
};
function deflateSync(data2, opts) {
  return dopt(data2, opts || {}, 0, 0);
}
function inflateSync(data2, opts) {
  return inflt(data2, { i: 2 }, opts && opts.out, opts && opts.dictionary);
}
var td = typeof TextDecoder != "undefined" && /* @__PURE__ */ new TextDecoder();
var tds = 0;
try {
  td.decode(et, { stream: true });
  tds = 1;
} catch (e) {
}

// src/game/terrain.ts
var T_WATER = 0;
var T_PLAIN = 1;
var T_FOREST = 2;
var T_HILLS = 3;
var T_MOUNTAIN = 4;
var RIVER_BIT = 8;
var TERRAIN = [
  { name: "Wasser", cost: 0, speed: 0, value: 0, defense: 0 },
  { name: "Ebene", cost: 1, speed: 1, value: 1, defense: 0 },
  { name: "Wald", cost: 1.25, speed: 0.7, value: 0.85, defense: 25 },
  { name: "H\xFCgel", cost: 1.6, speed: 0.55, value: 0.75, defense: 60 },
  { name: "Gebirge", cost: 2.6, speed: 0.25, value: 0.35, defense: 160 },
  { name: "W\xFCste", cost: 0.9, speed: 1.1, value: 0.25, defense: -10 },
  { name: "Vorberge", cost: 2, speed: 0.38, value: 0.55, defense: 100 }
];
var RIVER_COST = 2.5;
var RIVER_SPEED = 0.15;

// src/game/sim/types.ts
var TICKS_PER_SECOND = 10;
var SPAWN_RADIUS = 6;
var TEAM_REALMS = 4;
var TAX_CAP = 0.4;
var MAX_LEVEL = 5;
var UPGRADABLE = ["city", "barracks", "fort", "silo", "sam", "airport"];
var UPGRADE_MULT = [0, 0, 2, 6, 20, 70];
var ARENA_PRICE = 0.5;
var ARENA_BANNED = ["port", "market"];
var TOWER_HOLD = 10 * 10;
var MID_ZONE = 60;
var FLAG_ZONE = 100;
var FLAG_ZONE_SKY = 40;
var AA_TICKS = 8;

// src/game/sim/util.ts
function heapPush(hf, hn, f, n) {
  let i2 = hf.length;
  hf.push(f);
  hn.push(n);
  while (i2 > 0) {
    const p = i2 - 1 >> 1;
    if (hf[p] <= f) break;
    hf[i2] = hf[p];
    hn[i2] = hn[p];
    i2 = p;
  }
  hf[i2] = f;
  hn[i2] = n;
}
function heapPop(hf, hn) {
  const top = hn[0], lf = hf.pop(), ln2 = hn.pop();
  const len = hf.length;
  if (len) {
    let i2 = 0;
    for (; ; ) {
      const l = 2 * i2 + 1, r = l + 1;
      let m = i2, mf = lf;
      if (l < len && hf[l] < mf) {
        m = l;
        mf = hf[l];
      }
      if (r < len && hf[r] < mf) {
        m = r;
        mf = hf[r];
      }
      if (m === i2) break;
      hf[i2] = hf[m];
      hn[i2] = hn[m];
      i2 = m;
    }
    hf[i2] = lf;
    hn[i2] = ln2;
  }
  return top;
}
function mulberry32(seed) {
  let a = seed >>> 0;
  const f = (() => {
    a = a + 1831565813 | 0;
    let t = Math.imul(a ^ a >>> 15, 1 | a);
    t = t + Math.imul(t ^ t >>> 7, 61 | t) ^ t;
    return ((t ^ t >>> 14) >>> 0) / 4294967296;
  });
  f.state = () => a;
  f.setState = (s) => {
    a = s | 0;
  };
  return f;
}
function toB64(u82) {
  let s = "";
  for (let i2 = 0; i2 < u82.length; i2 += 32768) s += String.fromCharCode.apply(null, Array.from(u82.subarray(i2, i2 + 32768)));
  return btoa(s);
}
function fromB64(s) {
  const bin = atob(s), u = new Uint8Array(bin.length);
  for (let i2 = 0; i2 < bin.length; i2++) u[i2] = bin.charCodeAt(i2);
  return u;
}
var packI32 = (a) => toB64(deflateSync(new Uint8Array(a.buffer, a.byteOffset, a.byteLength)));
var unpackI32 = (s) => {
  const u = inflateSync(fromB64(s));
  return new Int32Array(u.buffer, u.byteOffset, u.byteLength >> 2).slice();
};
function enc(v) {
  if (v instanceof Set) return { $set: packI32(Int32Array.from(v)) };
  if (v instanceof Map) return { $map: [...v].map(([k, x2]) => [k, enc(x2)]) };
  if (v instanceof Int32Array) return { $i32: packI32(v) };
  if (Array.isArray(v)) return v.map(enc);
  if (v && typeof v === "object") {
    const o = {};
    for (const [k, x2] of Object.entries(v)) if (typeof x2 !== "function") o[k] = enc(x2);
    return o;
  }
  return v;
}
function dec(v) {
  if (Array.isArray(v)) return v.map(dec);
  if (v && typeof v === "object") {
    if ("$set" in v) return new Set(unpackI32(v.$set));
    if ("$map" in v) return new Map(v.$map.map(([k, x2]) => [k, dec(x2)]));
    if ("$i32" in v) return unpackI32(v.$i32);
    const o = {};
    for (const [k, x2] of Object.entries(v)) o[k] = dec(x2);
    return o;
  }
  return v;
}
function saveText(r, owner, scorched) {
  return `${r.vorn.slice(0, -1)},"owner":"${toB64(owner)}","scorched":"${toB64(scorched)}",${r.hinten.slice(1)}`;
}

// src/game/maps/arena.ts
var ARENA_W = 840;
var ARENA_H = 520;
var F_NONE = 0;
var F_LAVA = 1;
var F_WALL = 2;
var F_BRIDGE = 3;
var F_TOWER = 4;
var F_CHASM = 5;
var F_ROPE = 6;
var EDGE_RADIUS = 9;
var TOWER_SMALL = 6;
var TOWER_BIG = 12;
var ARENA_IDS = ["bruecken", "tor", "glut", "asche", "krater", "inseln"];
var MX = (ARENA_W - 1) / 2;
var MY = (ARENA_H - 1) / 2;
function segDist(x2, y, a, b) {
  const dx = b[0] - a[0], dy = b[1] - a[1], len = dx * dx + dy * dy;
  let t = len ? ((x2 - a[0]) * dx + (y - a[1]) * dy) / len : 0;
  t = t < 0 ? 0 : t > 1 ? 1 : t;
  const ex = x2 - a[0] - dx * t, ey = y - a[1] - dy * t;
  return Math.sqrt(ex * ex + ey * ey);
}
function onPath(x2, y, path6, half) {
  for (let i2 = 1; i2 < path6.length; i2++) if (segDist(x2, y, path6[i2 - 1], path6[i2]) <= half) return true;
  return false;
}
var disc = (x2, y, cx, cy, r) => (x2 - cx) * (x2 - cx) + (y - cy) * (y - cy) <= r * r;
var BRIDGE_TOWER_V = 185;
var ASH_TOWER_V = 150;
var SKY_TOWER_V = 150;
var GATE_TOWER_V = 220;
var SKY_TOWER_ISLE = 24;
var ISLES = [
  [60, MY, 62],
  [62, 68, 28],
  [66, 158, 18],
  [155, 112, 26],
  [150, 212, 20],
  [185, 36, 22],
  [222, 262, 24],
  [248, 170, 28],
  [292, 82, 20],
  [330, 232, 24],
  [338, 30, 18]
];
var LAYOUT = {
  // drei Hauptbrücken; außen Wasser bis um die Randtürme, innen zwei trockene Schluchten mit schwebendem Turm
  bruecken: (_x, v, d) => {
    if (d > 44) return {};
    if (Math.abs(v - 110) <= 9 || v >= 250) return { f: F_BRIDGE };
    if (v < 110) return disc(d, v, 0, 0, 18) ? {} : { water: true };
    if (disc(d, v, 0, BRIDGE_TOWER_V, 17)) return {};
    return { f: d <= 3 ? F_ROPE : F_CHASM };
  },
  // Mauer von Randturm zu Randturm, ein Tor; die kleinen Türme stehen in Kammern, die nur vom Tor aus erreichbar sind
  tor: (_x, v, d) => {
    if (disc(d, v, 0, GATE_TOWER_V, 14)) return {};
    if (d <= 4 && v > GATE_TOWER_V && v < 250) return {};
    if (d <= 6 && v >= MY - 14) return {};
    return d <= 6 || disc(d, v, 0, GATE_TOWER_V, 21) ? { f: F_WALL } : {};
  },
  // breiter Lavastrom, schmale geschwungene Pfade zur Mittelplattform mit dem großen Turm
  glut: (x2, v, d) => {
    if (d > 90) return {};
    if (disc(d, v, 0, MY, 30)) return {};
    return onPath(x2, v, [[MX - 96, 140], [MX - 62, 170], [MX - 48, 215], [MX - 20, 245]], 4) ? {} : { f: F_LAVA };
  },
  // Zickzack durch zwei Lavaflüsse; in der Mitte schwebende Türme mit Hängebrücken von beiden Seiten
  asche: (x2, v, d) => {
    if (Math.abs(x2 - 312) <= 12) return Math.abs(v - 80) <= 5 ? {} : { f: F_LAVA };
    if (d <= 60) {
      if (MY - v <= 5) return { f: F_BRIDGE };
      if (disc(d, v, 0, ASH_TOWER_V, 16)) return {};
      if (Math.abs(v - ASH_TOWER_V) <= 3) return { f: F_ROPE };
      return { f: disc(d, v, 0, ASH_TOWER_V, 46) ? F_CHASM : F_LAVA };
    }
    return x2 > 324 && x2 < 352 && Math.abs(MY - v - 60) <= 6 ? { f: F_LAVA } : {};
  },
  // Kratersee, in der Mitte festes Land mit dem großen Turm, erreichbar über schräge Stege
  krater: (x2, v, d) => {
    const r = Math.sqrt(d * d + (MY - v) * (MY - v));
    if (r <= 48) return {};
    if (r <= 170) return onPath(x2, v, [[MX - 175, 150], [MX - 100, 212], [MX - 40, 240]], 4) ? {} : { f: F_LAVA };
    return d <= 8 && Math.abs(v - 45) > 5 ? { f: F_LAVA } : {};
  },
  // viele kleine schwebende Inseln: nur per Flugzeug erreichbar
  inseln: (x2, v, d) => {
    if (disc(d, v, 0, SKY_TOWER_V, SKY_TOWER_ISLE)) return {};
    for (const [ix, iy, r] of ISLES) if (disc(x2, v, ix, iy, r)) return {};
    return { f: F_CHASM };
  }
};
function towersOf(id) {
  const x2 = Math.floor(ARENA_W / 2);
  const pair = (v) => [{ x: x2, y: v, r: TOWER_SMALL, side: 0 }, { x: x2, y: ARENA_H - 1 - v, r: TOWER_SMALL, side: 1 }];
  if (id === "bruecken") return pair(BRIDGE_TOWER_V);
  if (id === "tor") return pair(GATE_TOWER_V).map((t) => ({ ...t, r: 5 }));
  if (id === "asche") return pair(ASH_TOWER_V);
  if (id === "inseln") return pair(SKY_TOWER_V);
  return [{ x: x2, y: Math.floor(ARENA_H / 2), r: TOWER_BIG, side: 2 }];
}
var HOLES = [
  [130, 70, 11],
  [105, 185, 8],
  [178, 232, 10],
  [222, 40, 9],
  [248, 138, 13],
  [160, 128, 6],
  [270, 228, 7],
  [60, 40, 10]
];
var PATCHES = [
  [150, 95, 32, T_FOREST],
  [205, 170, 22, T_HILLS],
  [115, 400, 40, T_FOREST],
  [240, 350, 24, T_HILLS],
  [265, 65, 28, T_FOREST],
  [170, 465, 22, T_HILLS],
  [255, 240, 18, T_FOREST]
];
function b64(u) {
  if (typeof btoa !== "function") return globalThis.Buffer.from(u).toString("base64");
  let s = "";
  for (let i2 = 0; i2 < u.length; i2 += 32768) s += String.fromCharCode(...u.subarray(i2, i2 + 32768));
  return btoa(s);
}
function buildArena(id) {
  const W = ARENA_W, H = ARENA_H;
  const terrain = new Uint8Array(W * H), voids = new Uint8Array(W * H), features = new Uint8Array(W * H);
  const theme = id === "glut" || id === "asche" || id === "krater" ? "lava" : id === "inseln" ? "himmel" : "stein";
  const towers = towersOf(id);
  const edges = [{ x: Math.floor(W / 2), y: 0 }, { x: Math.floor(W / 2), y: H - 1 }];
  for (let y = 0; y < H; y++) for (let x2 = 0; x2 < W; x2++) {
    const i2 = y * W + x2;
    const lx = x2 < W / 2 ? x2 : W - 1 - x2, d = MX - lx, v = y < H / 2 ? y : H - 1 - y;
    let t = T_PLAIN;
    if (id !== "inseln") {
      for (const [px, py, pr, pt] of PATCHES) if (disc(lx, y, px, py, pr)) t = pt;
    }
    const cell = LAYOUT[id](lx, v, d);
    let water = !!cell.water, f = cell.f ?? F_NONE;
    if (theme === "lava" && f === F_NONE) {
      for (const [hx, hy, hr] of HOLES) if (disc(lx, v, hx, hy, hr)) f = F_CHASM;
    }
    for (const tw of towers) if (disc(x2, y, MX, tw.y, tw.r)) {
      f = F_TOWER;
      water = false;
    }
    for (const e of edges) if (disc(x2, y, MX, e.y, EDGE_RADIUS)) {
      f = F_TOWER;
      water = false;
    }
    features[i2] = f;
    if (f === F_LAVA || f === F_WALL || f === F_TOWER || f === F_CHASM) {
      terrain[i2] = T_WATER;
      voids[i2] = 1;
    } else terrain[i2] = water ? T_WATER : f === F_BRIDGE || f === F_ROPE ? T_PLAIN : t;
  }
  const sy = Math.floor(H / 2), sx = 60;
  return {
    MAP_W: W,
    MAP_H: H,
    MAP_SITES: [{ name: "West", x: sx, y: sy }, { name: "Ost", x: W - 1 - sx, y: sy }],
    MAP_DATA: b64(deflateSync(terrain)),
    MAP_VOID: b64(deflateSync(voids)),
    arena: { features, towers, edges, theme, airOnly: id === "inseln", freeRadius: id === "inseln" ? SKY_TOWER_ISLE : 0 }
  };
}

// src/game/maps/lernkarte.ts
var LERN_W = 120;
var LERN_H = 70;
function b642(u) {
  if (typeof btoa !== "function") return globalThis.Buffer.from(u).toString("base64");
  let s = "";
  for (let i2 = 0; i2 < u.length; i2 += 32768) s += String.fromCharCode(...u.subarray(i2, i2 + 32768));
  return btoa(s);
}
function noise(x2, y, n) {
  let h = Math.imul(x2 + 17, 374761393) ^ Math.imul(y + 31, 668265263);
  h = Math.imul(h ^ h >>> 13, 1274126177);
  return ((h ^ h >>> 16) >>> 0) % n;
}
function isle(x2, y, cx, cy, rx, ry) {
  const dx = x2 - cx, dy = y - cy;
  const wob = noise(x2 >> 1, y >> 1, 5) - 2;
  const ax = rx + wob, ay = ry + wob;
  return dx * dx * ay * ay + dy * dy * ax * ax <= ax * ax * ay * ay;
}
var disc2 = (x2, y, cx, cy, r) => (x2 - cx) * (x2 - cx) + (y - cy) * (y - cy) <= r * r;
function buildLernkarte() {
  const t = new Uint8Array(LERN_W * LERN_H);
  for (let y = 0; y < LERN_H; y++) for (let x2 = 0; x2 < LERN_W; x2++) {
    if (!(isle(x2, y, 40, 35, 34, 26) || isle(x2, y, 100, 35, 16, 21))) continue;
    let k = T_PLAIN;
    if (disc2(x2, y, 28, 18, 7) || disc2(x2, y, 50, 52, 8) || disc2(x2, y, 108, 48, 6)) k = T_FOREST;
    if (disc2(x2, y, 58, 28, 5) || disc2(x2, y, 104, 22, 5)) k = T_HILLS;
    t[y * LERN_W + x2] = k;
  }
  return {
    MAP_W: LERN_W,
    MAP_H: LERN_H,
    // Reihenfolge ist fest: Du, Gegner auf deiner Insel, Gegner auf der Nachbarinsel
    MAP_SITES: [{ name: "Du", x: 18, y: 35 }, { name: "Nordwacht", x: 62, y: 38 }, { name: "Inselfeste", x: 100, y: 35 }],
    MAP_DATA: b642(deflateSync(t))
  };
}

// src/game/maps/grenzland.ts
var GRENZ_W = 850;
var GRENZ_H = 510;
var K = 0.85;
var GRENZ_START = { x: 706, y: 400 };
var GRENZ_NAH = [[664, 380], [706, 357], [748, 380], [750, 424], [706, 445], [660, 424], [606, 352], [612, 470], [706, 290], [800, 340]];
function hash(x2, y, seed) {
  let h = Math.imul(x2 + seed, 374761393) ^ Math.imul(y + seed * 7, 668265263);
  h = Math.imul(h ^ h >>> 13, 1274126177);
  return ((h ^ h >>> 16) >>> 0) / 4294967296;
}
function noise2(x2, y, size, seed) {
  const gx = x2 / size | 0, gy = y / size | 0;
  let fx = x2 / size - gx, fy = y / size - gy;
  fx = fx * fx * (3 - 2 * fx);
  fy = fy * fy * (3 - 2 * fy);
  const a = hash(gx, gy, seed), b = hash(gx + 1, gy, seed), c = hash(gx, gy + 1, seed), d = hash(gx + 1, gy + 1, seed);
  return (a + (b - a) * fx) * (1 - fy) + (c + (d - c) * fx) * fy;
}
var fbm = (x2, y, size, seed) => noise2(x2, y, size, seed) * 0.7 + noise2(x2, y, size / 4, seed + 101) * 0.3;
var clamp01 = (v) => v < 0 ? 0 : v > 1 ? 1 : v;
var near = (x2, y, cx, cy, r) => (x2 - cx) * (x2 - cx) + (y - cy) * (y - cy) < r * r;
function segDist2(x2, y, a, b) {
  const dx = b[0] - a[0], dy = b[1] - a[1], len = dx * dx + dy * dy;
  const t = clamp01(((x2 - a[0]) * dx + (y - a[1]) * dy) / len);
  const ex = x2 - a[0] - dx * t, ey = y - a[1] - dy * t;
  return Math.sqrt(ex * ex + ey * ey);
}
var RIDGES = [[[230, 190], [370, 260], [520, 245], [650, 300]], [[300, 470], [400, 425], [510, 465]]];
var PASSES = [[372, 260], [522, 246], [405, 426]];
var RIVERS = [
  [[340, 225], [345, 165], [295, 100], [300, -10]],
  [[545, 285], [560, 360], [625, 440], [640, 520], [665, 610]],
  [[255, 235], [190, 285], [130, 300], [60, 275]],
  [[600, 250], [620, 175]]
];
function build() {
  const W = GRENZ_W, H = GRENZ_H;
  const t = new Uint8Array(W * H);
  for (let py = 0; py < H; py++) for (let px = 0; px < W; px++) {
    const x2 = px / K, y = py / K, DW = W / K, DH = H / K;
    const corner = 400 * clamp01((x2 - 640) / 180) * clamp01((y - 340) / 140);
    const edge = Math.min(x2, y, DW - 1 - x2 + corner, DH - 1 - y + corner);
    let water = edge < 22 + 75 * fbm(x2, y, 110, 1);
    const wob = 50 * fbm(x2, y, 60, 2);
    if (near(x2, y, 0, 300, 125 + wob) || near(x2, y, 1e3, 0, 120 + wob)) water = true;
    if (near(x2, y, 600, 160, 22 + wob * 0.6)) water = true;
    if (near(x2, y, 62, 320, 18 + wob * 0.7) || near(x2, y, 955, 55, 16 + wob * 0.7)) water = false;
    if (water) continue;
    let ridge = 1e9;
    for (const r of RIDGES) for (let i2 = 1; i2 < r.length; i2++) ridge = Math.min(ridge, segDist2(x2, y, r[i2 - 1], r[i2]));
    const n = fbm(x2, y, 45, 3);
    let k = T_PLAIN;
    if (fbm(x2, y, 70, 4) > 0.62) k = T_FOREST;
    if (fbm(x2, y, 55, 5) > 0.73 || ridge < 22 + 50 * n) k = T_HILLS;
    if (ridge < 4 + 30 * n && !PASSES.some(([ax, ay]) => near(x2, y, ax, ay, 16 + 22 * n))) k = T_MOUNTAIN;
    if (near(x2, y, GRENZ_START.x / K, GRENZ_START.y / K, 80) && k > T_FOREST) k = T_PLAIN;
    t[py * W + px] = k;
  }
  RIVERS.forEach((r, ri) => {
    for (let i2 = 1; i2 < r.length; i2++) {
      const [ax, ay] = r[i2 - 1], [bx, by] = r[i2];
      const dx = bx - ax, dy = by - ay, len = Math.sqrt(dx * dx + dy * dy), steps = Math.ceil(len * 1.2);
      for (let s = 0; s <= steps; s++) {
        const q = s / steps;
        const off = (noise2(s, i2 * 97, 22, 20 + ri) - 0.5) * 34 * 4 * q * (1 - q);
        const cx = (ax + dx * q - dy / len * off) * K, cy = (ay + dy * q + dx / len * off) * K;
        for (let yy = cy - 1.5 | 0; yy <= cy + 1.5; yy++) for (let xx = cx - 1.5 | 0; xx <= cx + 1.5; xx++) {
          if (xx < 0 || yy < 0 || xx >= W || yy >= H || (xx - cx) * (xx - cx) + (yy - cy) * (yy - cy) > 2.3) continue;
          if (t[yy * W + xx] !== T_WATER) t[yy * W + xx] = T_PLAIN | RIVER_BIT;
        }
      }
    }
  });
  return t;
}
var data = "";
var grenzland = {
  MAP_W: GRENZ_W,
  MAP_H: GRENZ_H,
  MAP_SITES: [
    ["Nordmark", 150, 115],
    ["Westwacht", 260, 90],
    ["Hochland", 430, 100],
    ["Seeburg", 540, 80],
    ["Eichgau", 720, 100],
    ["Ostgrenze", 860, 150],
    ["Flusslande", 760, 215],
    ["Steinfeld", 910, 270],
    ["Passh\xF6he", 640, 235],
    ["Auental", 465, 170],
    ["Waldmark", 180, 190],
    ["Bergheim", 265, 330],
    ["S\xFCdwest", 165, 440],
    ["K\xFCstenland", 260, 510],
    ["S\xFCdtal", 380, 540],
    ["Sonnfeld", 525, 535],
    ["Mittelgau", 525, 380],
    ["Rabenfels", 400, 355],
    ["Kronland", 695, 300],
    ["Erlenbruch", 620, 540]
  ].map(([name, x2, y]) => ({ name, x: Math.round(x2 * K), y: Math.round(y * K) })),
  get MAP_DATA() {
    return data ||= b642(deflateSync(build()));
  }
};

// src/game/maps/mapdata.ts
var MAP_W = 1400;
var MAP_H = 1140;
var MAP_SITES = [{ "name": "Gallia", "x": 380, "y": 781 }, { "name": "Hispania", "x": 208, "y": 974 }, { "name": "Lusitania", "x": 95, "y": 971 }, { "name": "Britannia", "x": 329, "y": 617 }, { "name": "Hibernia", "x": 217, "y": 566 }, { "name": "Caledonia", "x": 307, "y": 476 }, { "name": "Germania", "x": 541, "y": 680 }, { "name": "Italia", "x": 591, "y": 949 }, { "name": "Polonia", "x": 721, "y": 649 }, { "name": "Scandia", "x": 626, "y": 393 }, { "name": "Finnia", "x": 774, "y": 314 }, { "name": "Ruthenia", "x": 955, "y": 683 }, { "name": "Moscovia", "x": 1023, "y": 468 }, { "name": "Hellas", "x": 821, "y": 1026 }, { "name": "Dacia", "x": 858, "y": 829 }, { "name": "Pannonia", "x": 726, "y": 796 }, { "name": "Anatolia", "x": 1086, "y": 985 }, { "name": "Bohemia", "x": 639, "y": 722 }, { "name": "Batavia", "x": 458, "y": 644 }, { "name": "Baltia", "x": 790, "y": 490 }, { "name": "Dania", "x": 537, "y": 532 }, { "name": "Illyria", "x": 689, "y": 901 }, { "name": "Thracia", "x": 899, "y": 918 }, { "name": "Islandia", "x": 175, "y": 172 }, { "name": "Mauretania", "x": 118, "y": 1139 }, { "name": "Numidia", "x": 399, "y": 1139 }, { "name": "Novgorod", "x": 906, "y": 378 }, { "name": "Helvetia", "x": 501, "y": 817 }, { "name": "Austria", "x": 645, "y": 791 }, { "name": "Sicilia", "x": 635, "y": 1105 }, { "name": "Kaukasia", "x": 1288, "y": 788 }, { "name": "Volga", "x": 1182, "y": 517 }, { "name": "Aquitania", "x": 316, "y": 865 }, { "name": "Burgundia", "x": 429, "y": 802 }, { "name": "Bretagne", "x": 274, "y": 741 }, { "name": "Navarra", "x": 271, "y": 911 }, { "name": "Andalusia", "x": 161, "y": 1060 }, { "name": "Catalonia", "x": 339, "y": 953 }, { "name": "Wales", "x": 285, "y": 615 }, { "name": "Saxonia", "x": 599, "y": 687 }, { "name": "Bavaria", "x": 570, "y": 763 }, { "name": "Prussia", "x": 741, "y": 578 }, { "name": "Lombardia", "x": 528, "y": 858 }, { "name": "Neapolis", "x": 663, "y": 1002 }, { "name": "Sardinia", "x": 508, "y": 1026 }, { "name": "Corsica", "x": 513, "y": 960 }, { "name": "Norvegia", "x": 544, "y": 361 }, { "name": "Lapponia", "x": 702, "y": 165 }, { "name": "Livonia", "x": 816, "y": 448 }, { "name": "Lithuania", "x": 791, "y": 546 }, { "name": "Krim", "x": 1056, "y": 792 }, { "name": "Kiew", "x": 936, "y": 656 }, { "name": "Serbia", "x": 782, "y": 900 }, { "name": "Cyprus", "x": 1127, "y": 1105 }, { "name": "Bulgaria", "x": 880, "y": 909 }, { "name": "Kurland", "x": 748, "y": 497 }];
var MAP_DATA = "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";

// src/game/maps/laender/index.ts
var LAENDER = [
  { "id": "austria", "name": "\xD6sterreich", "kontinent": "Europa", "orte": 25, "text": "Alpen, Donau und Seen \u2013 ohne Meer, ein reines Landspiel. 25 Reiche." },
  { "id": "italy", "name": "Italien", "kontinent": "Europa", "orte": 29, "text": "Alpen, Apennin, Sizilien und Sardinien. Stadtstaaten wie Venedig, Genua, Florenz. 29 Reiche." },
  { "id": "britain", "name": "Britannien und Irland", "kontinent": "Europa", "orte": 33, "text": "Fast nur K\xFCsten und Inseln \u2013 ideal f\xFCr Flotten. Wessex, Mercia, Schottland. 33 Reiche.", "auch": "England Gro\xDFbritannien" },
  { "id": "germany", "name": "Deutschland", "kontinent": "Europa", "orte": 39, "text": "Fl\xFCsse, Mittelgebirge, Nord- und Ostsee. Von Schleswig bis Bayern. 39 Reiche." },
  { "id": "grc", "name": "Griechenland", "kontinent": "Europa", "orte": 34, "text": "Gebirge und unz\xE4hlige Inseln \u2013 wer die Flotte hat, hat die \xC4g\xE4is. 34 Reiche." },
  { "id": "che", "name": "Schweiz", "kontinent": "Europa", "orte": 34, "text": "Mittelland und Hochalpen, ohne Meer. Die T\xE4ler sind die Wege durchs Gebirge. 34 Reiche.", "auch": "Helvetia" },
  { "id": "japan", "name": "Japan", "kontinent": "Asien", "orte": 47, "text": "Gebirgige Inselkette, viel Seefahrt. Die alten Provinzen von Satsuma bis Ezo. 47 Reiche." },
  { "id": "chl", "name": "Chile", "kontinent": "S\xFCdamerika", "orte": 34, "text": "Schmal und sehr lang: Anden, Atacama und die Fjorde Patagoniens. 34 Reiche." },
  { "id": "alb", "name": "Albanien", "kontinent": "Europa", "orte": 26, "text": "Berge fast \xFCberall, davor ein schmaler K\xFCstenstreifen an der Adria. 26 Reiche." },
  { "id": "and", "name": "Andorra", "kontinent": "Europa", "orte": 14, "text": "Zwergstaat in den Pyren\xE4en: enge T\xE4ler zwischen hohen Gipfeln. 14 Reiche." },
  { "id": "bel", "name": "Belgien", "kontinent": "Europa", "orte": 15, "text": "Flaches Flandern im Norden, die W\xE4lder der Ardennen im S\xFCden. 15 Reiche." },
  { "id": "blr", "name": "Belarus", "kontinent": "Europa", "orte": 15, "text": "Weites, flaches Waldland ohne Meer und ohne Gebirge. 15 Reiche.", "auch": "Wei\xDFrussland" },
  { "id": "bih", "name": "Bosnien und Herzegowina", "kontinent": "Europa", "orte": 20, "text": "Bergland der Dinariden, im Norden die Ebene an der Save. 20 Reiche." },
  { "id": "bgr", "name": "Bulgarien", "kontinent": "Europa", "orte": 27, "text": "Der Balkan teilt das Land, im Osten liegt das Schwarze Meer. 27 Reiche." },
  { "id": "dnk", "name": "D\xE4nemark", "kontinent": "Europa", "orte": 16, "text": "Halbinsel und viele Inseln \u2013 ohne Schiffe kommt hier keiner weit. 16 Reiche." },
  { "id": "est", "name": "Estland", "kontinent": "Europa", "orte": 18, "text": "Flaches Waldland mit gro\xDFen Inseln in der Ostsee. 18 Reiche." },
  { "id": "fin", "name": "Finnland", "kontinent": "Europa", "orte": 34, "text": "Tausende Seen im S\xFCden, weites Lappland im Norden. 34 Reiche." },
  { "id": "fra", "name": "Frankreich", "kontinent": "Europa", "orte": 34, "text": "Weite Ebenen und gro\xDFe Fl\xFCsse, gesch\xFCtzt von Alpen und Pyren\xE4en. 34 Reiche." },
  { "id": "gbr", "name": "Vereinigtes K\xF6nigreich", "kontinent": "Europa", "orte": 34, "text": "Von Cornwall bis zu den Shetlands, dazu Nordirland \xFCber dem Meer. 34 Reiche.", "auch": "Gro\xDFbritannien England Schottland Wales UK" },
  { "id": "irl", "name": "Irland", "kontinent": "Europa", "orte": 32, "text": "Gr\xFCne Insel: flache Mitte, H\xFCgel an den K\xFCsten. 32 Reiche." },
  { "id": "isl", "name": "Island", "kontinent": "Europa", "orte": 17, "text": "Baumarme Insel mit tiefen Fjorden und kargem Hochland. 17 Reiche." },
  { "id": "kos", "name": "Kosovo", "kontinent": "Europa", "orte": 30, "text": "Zwei Becken, rundum von Bergen eingeschlossen. 30 Reiche." },
  { "id": "hrv", "name": "Kroatien", "kontinent": "Europa", "orte": 27, "text": "Bogenf\xF6rmig: Slawonien im Osten, Dalmatiens Inselkette im S\xFCden. 27 Reiche." },
  { "id": "lva", "name": "Lettland", "kontinent": "Europa", "orte": 34, "text": "Flaches Land um die Bucht von Riga, durchflossen von der D\xFCna. 34 Reiche." },
  { "id": "lie", "name": "Liechtenstein", "kontinent": "Europa", "orte": 15, "text": "Das Rheintal im Westen, steile Alpen im Osten. 15 Reiche." },
  { "id": "ltu", "name": "Litauen", "kontinent": "Europa", "orte": 20, "text": "Ebenen und W\xE4lder an der Memel, ein kurzes St\xFCck Ostseek\xFCste. 20 Reiche." },
  { "id": "lux", "name": "Luxemburg", "kontinent": "Europa", "orte": 14, "text": "Kleines H\xFCgelland zwischen \xD6sling und Mosel, ohne Meer. 14 Reiche." },
  { "id": "mlt", "name": "Malta", "kontinent": "Europa", "orte": 34, "text": "Malta und Gozo: zwei kleine Inseln, um jeden Hafen wird gek\xE4mpft. 34 Reiche." },
  { "id": "mda", "name": "Moldau", "kontinent": "Europa", "orte": 34, "text": "Langes, flaches Land zwischen Pruth und Dnister. 34 Reiche.", "auch": "Moldawien Republik Moldau" },
  { "id": "mco", "name": "Monaco", "kontinent": "Europa", "orte": 12, "text": "Zwergstaat am Steilhang: Viertel gegen Viertel. 12 Reiche." },
  { "id": "mne", "name": "Montenegro", "kontinent": "Europa", "orte": 20, "text": "Schwarze Berge bis fast ans Meer, wenige T\xE4ler als Wege. 20 Reiche." },
  { "id": "nld", "name": "Niederlande", "kontinent": "Europa", "orte": 23, "text": "Flach wie ein Brett, durchzogen von Rhein, Maas und Wasserfl\xE4chen. 23 Reiche.", "auch": "Holland" },
  { "id": "mkd", "name": "Nordmazedonien", "kontinent": "Europa", "orte": 34, "text": "Becken und Bergz\xFCge im Wechsel, der Vardar verbindet sie. 34 Reiche.", "auch": "Mazedonien" },
  { "id": "nor", "name": "Norwegen", "kontinent": "Europa", "orte": 34, "text": "Lang und zerkl\xFCftet: Fjorde, Inseln und Gebirge bis zum Nordkap. 34 Reiche." },
  { "id": "pol", "name": "Polen", "kontinent": "Europa", "orte": 34, "text": "Gro\xDFe Ebene mit Weichsel und Oder, im S\xFCden die Karpaten. 34 Reiche." },
  { "id": "prt", "name": "Portugal", "kontinent": "Europa", "orte": 20, "text": "Bergiger Norden, flacher S\xFCden und eine lange Atlantikk\xFCste. 20 Reiche." },
  { "id": "rou", "name": "Rum\xE4nien", "kontinent": "Europa", "orte": 34, "text": "Der Karpatenbogen umschlie\xDFt Siebenb\xFCrgen, au\xDFen liegen weite Ebenen. 34 Reiche." },
  { "id": "rus", "name": "Russland", "kontinent": "Europa", "orte": 46, "text": "Das gr\xF6\xDFte Land der Erde: von der Ostsee bis Kamtschatka. 46 Reiche." },
  { "id": "smr", "name": "San Marino", "kontinent": "Europa", "orte": 14, "text": "Zwergstaat rund um den Monte Titano. 14 Reiche." },
  { "id": "swe", "name": "Schweden", "kontinent": "Europa", "orte": 34, "text": "W\xE4lder und Seen, Gebirge im Westen, eine lange Ostseek\xFCste. 34 Reiche." },
  { "id": "srb", "name": "Serbien", "kontinent": "Europa", "orte": 30, "text": "Flache Vojvodina im Norden, Bergland im S\xFCden. 30 Reiche." },
  { "id": "svk", "name": "Slowakei", "kontinent": "Europa", "orte": 18, "text": "Die Tatra in der Mitte, Ebenen an der Donau. 18 Reiche." },
  { "id": "svn", "name": "Slowenien", "kontinent": "Europa", "orte": 34, "text": "Alpen, Karst und H\xFCgel, dazu ein kleines St\xFCck Adria. 34 Reiche." },
  { "id": "esp", "name": "Spanien", "kontinent": "Europa", "orte": 33, "text": "Weite Hochebenen zwischen Bergketten, dazu die Balearen. 33 Reiche." },
  { "id": "cze", "name": "Tschechien", "kontinent": "Europa", "orte": 18, "text": "B\xF6hmen und M\xE4hren, eingerahmt von Mittelgebirgen. 18 Reiche.", "auch": "Tschechische Republik" },
  { "id": "ukr", "name": "Ukraine", "kontinent": "Europa", "orte": 34, "text": "Weite Steppen am Dnepr, die Karpaten im Westen, die Krim im S\xFCden. 34 Reiche." },
  { "id": "hun", "name": "Ungarn", "kontinent": "Europa", "orte": 34, "text": "Flache Puszta an Donau und Thei\xDF, dazu der Plattensee. 34 Reiche." },
  { "id": "vat", "name": "Vatikanstadt", "kontinent": "Europa", "orte": 14, "text": "Der kleinste Staat der Welt: Dom, G\xE4rten und Mauern als Schlachtfeld. 14 Reiche.", "auch": "Vatikan" },
  { "id": "cyp", "name": "Zypern", "kontinent": "Europa", "orte": 20, "text": "Mittelmeerinsel mit dem Troodos-Gebirge und einer offenen Ebene. 20 Reiche." },
  { "id": "afg", "name": "Afghanistan", "kontinent": "Asien", "orte": 34, "text": "Der Hindukusch teilt das Land, im S\xFCden liegt W\xFCste. 34 Reiche." },
  { "id": "arm", "name": "Armenien", "kontinent": "Asien", "orte": 16, "text": "Hochland um den Sewansee, P\xE4sse entscheiden. 16 Reiche." },
  { "id": "aze", "name": "Aserbaidschan", "kontinent": "Asien", "orte": 34, "text": "Tiefland an der Kura zwischen zwei Gebirgen, Nachitschewan liegt abseits. 34 Reiche." },
  { "id": "bhr", "name": "Bahrain", "kontinent": "Asien", "orte": 19, "text": "Kleine W\xFCsteninseln im Persischen Golf. 19 Reiche." },
  { "id": "bgd", "name": "Bangladesch", "kontinent": "Asien", "orte": 16, "text": "Flaches Delta von Ganges und Brahmaputra, \xFCberall Fl\xFCsse. 16 Reiche." },
  { "id": "btn", "name": "Bhutan", "kontinent": "Asien", "orte": 20, "text": "Himalaja pur: tiefe T\xE4ler zwischen Eis und Fels. 20 Reiche." },
  { "id": "brn", "name": "Brunei", "kontinent": "Asien", "orte": 16, "text": "Zwei getrennte St\xFCcke Regenwald an der K\xFCste Borneos. 16 Reiche." },
  { "id": "chn", "name": "China", "kontinent": "Asien", "orte": 46, "text": "Dichter Osten, Hochland von Tibet, W\xFCsten im Norden \u2013 riesig. 46 Reiche." },
  { "id": "geo", "name": "Georgien", "kontinent": "Asien", "orte": 17, "text": "Zwischen Gro\xDFem und Kleinem Kaukasus bleibt nur ein breites Tal. 17 Reiche." },
  { "id": "ind", "name": "Indien", "kontinent": "Asien", "orte": 34, "text": "Vom Himalaja \xFCber die Gangesebene bis zur S\xFCdspitze. 34 Reiche." },
  { "id": "idn", "name": "Indonesien", "kontinent": "Asien", "orte": 34, "text": "Tausende Inseln von Sumatra bis Neuguinea \u2013 ein Spiel der Flotten. 34 Reiche." },
  { "id": "irq", "name": "Irak", "kontinent": "Asien", "orte": 34, "text": "Euphrat und Tigris durch Ebene und W\xFCste. 34 Reiche." },
  { "id": "irn", "name": "Iran", "kontinent": "Asien", "orte": 34, "text": "Hochland zwischen Zagros und Elburs, in der Mitte W\xFCsten. 34 Reiche.", "auch": "Persien" },
  { "id": "isr", "name": "Israel", "kontinent": "Asien", "orte": 23, "text": "Schmales Land: gr\xFCner Norden, im S\xFCden die W\xFCste Negev. 23 Reiche." },
  { "id": "yem", "name": "Jemen", "kontinent": "Asien", "orte": 29, "text": "Bergland im Westen, W\xFCste im Nordosten, weit drau\xDFen Sokotra. 29 Reiche." },
  { "id": "jor", "name": "Jordanien", "kontinent": "Asien", "orte": 13, "text": "Bergkante am Jordangraben, dahinter offene W\xFCste. 13 Reiche." },
  { "id": "khm", "name": "Kambodscha", "kontinent": "Asien", "orte": 28, "text": "Ebenen am Mekong rund um den See Tonle Sap. 28 Reiche." },
  { "id": "kaz", "name": "Kasachstan", "kontinent": "Asien", "orte": 34, "text": "Endlose Steppe vom Kaspischen Meer bis zum Altai. 34 Reiche." },
  { "id": "qat", "name": "Katar", "kontinent": "Asien", "orte": 19, "text": "Flache W\xFCstenhalbinsel, von drei Seiten Meer. 19 Reiche." },
  { "id": "kgz", "name": "Kirgisistan", "kontinent": "Asien", "orte": 17, "text": "Fast nur Hochgebirge, die T\xE4ler sind kostbar. 17 Reiche.", "auch": "Kirgistan Kirgisien" },
  { "id": "kwt", "name": "Kuwait", "kontinent": "Asien", "orte": 16, "text": "Kleine W\xFCste an einer tiefen Bucht. 16 Reiche." },
  { "id": "lao", "name": "Laos", "kontinent": "Asien", "orte": 20, "text": "Langes Bergland am Mekong, ohne Meer. 20 Reiche." },
  { "id": "lbn", "name": "Libanon", "kontinent": "Asien", "orte": 22, "text": "Zwei Bergketten, dazwischen die Bekaa-Ebene. 22 Reiche." },
  { "id": "mys", "name": "Malaysia", "kontinent": "Asien", "orte": 34, "text": "Zwei H\xE4lften: die Halbinsel und Nord-Borneo, dazwischen Meer. 34 Reiche." },
  { "id": "mdv", "name": "Malediven", "kontinent": "Asien", "orte": 21, "text": "Lange Kette kleiner Atolle, jeder Zug geht \xFCbers Wasser. 21 Reiche." },
  { "id": "mng", "name": "Mongolei", "kontinent": "Asien", "orte": 34, "text": "Grasland im Norden, die W\xFCste Gobi im S\xFCden. 34 Reiche." },
  { "id": "mmr", "name": "Myanmar", "kontinent": "Asien", "orte": 34, "text": "Das Tal des Irrawaddy zwischen Bergketten, im S\xFCden ein langer Schwanz. 34 Reiche.", "auch": "Birma Burma" },
  { "id": "npl", "name": "Nepal", "kontinent": "Asien", "orte": 30, "text": "Vom flachen Terai bis hinauf zum Dach der Welt. 30 Reiche." },
  { "id": "prk", "name": "Nordkorea", "kontinent": "Asien", "orte": 34, "text": "Viel Bergland, die Ebenen liegen im Westen. 34 Reiche.", "auch": "Korea" },
  { "id": "omn", "name": "Oman", "kontinent": "Asien", "orte": 20, "text": "W\xFCste und Hadschar-Gebirge, dazu Musandam an der Meerenge. 20 Reiche." },
  { "id": "pak", "name": "Pakistan", "kontinent": "Asien", "orte": 34, "text": "Der Indus flie\xDFt vom Karakorum bis zum Meer. 34 Reiche." },
  { "id": "phl", "name": "Philippinen", "kontinent": "Asien", "orte": 33, "text": "Von Luzon bis Mindanao: Inseln \xFCber Inseln. 33 Reiche." },
  { "id": "sau", "name": "Saudi-Arabien", "kontinent": "Asien", "orte": 34, "text": "W\xFCste zwischen Rotem Meer und Persischem Golf. 34 Reiche." },
  { "id": "sgp", "name": "Singapur", "kontinent": "Asien", "orte": 17, "text": "Eine einzige kleine Insel, Stadtteil gegen Stadtteil. 17 Reiche." },
  { "id": "lka", "name": "Sri Lanka", "kontinent": "Asien", "orte": 26, "text": "Tropische Insel mit Bergland in der Mitte. 26 Reiche.", "auch": "Ceylon" },
  { "id": "kor", "name": "S\xFCdkorea", "kontinent": "Asien", "orte": 34, "text": "Berge im Osten, Ebenen und unz\xE4hlige Inseln im Westen. 34 Reiche.", "auch": "Korea" },
  { "id": "syr", "name": "Syrien", "kontinent": "Asien", "orte": 22, "text": "Der Euphrat durch die Steppe, Berge an der K\xFCste. 22 Reiche." },
  { "id": "tjk", "name": "Tadschikistan", "kontinent": "Asien", "orte": 23, "text": "Pamir und tiefe T\xE4ler: das Gebirge bestimmt alles. 23 Reiche." },
  { "id": "twn", "name": "Taiwan", "kontinent": "Asien", "orte": 20, "text": "Hohe Berge in der Mitte, die Ebene liegt im Westen. 20 Reiche.", "auch": "Formosa" },
  { "id": "tha", "name": "Thailand", "kontinent": "Asien", "orte": 34, "text": "Breite Ebene in der Mitte, dazu ein langer, schmaler S\xFCden. 34 Reiche." },
  { "id": "tls", "name": "Timor-Leste", "kontinent": "Asien", "orte": 13, "text": "Bergige Osth\xE4lfte einer Insel, dazu ein St\xFCck ganz im Westen. 13 Reiche.", "auch": "Osttimor" },
  { "id": "tur", "name": "T\xFCrkei", "kontinent": "Asien", "orte": 34, "text": "Anatolisches Hochland zwischen drei Meeren, im Osten hohe Berge. 34 Reiche.", "auch": "T\xFCrkiye" },
  { "id": "tkm", "name": "Turkmenistan", "kontinent": "Asien", "orte": 16, "text": "Die Karakum-W\xFCste f\xFCllt fast das ganze Land. 16 Reiche." },
  { "id": "uzb", "name": "Usbekistan", "kontinent": "Asien", "orte": 34, "text": "W\xFCste Kysylkum, im Osten das fruchtbare Fergana-Tal. 34 Reiche." },
  { "id": "are", "name": "Vereinigte Arabische Emirate", "kontinent": "Asien", "orte": 20, "text": "Lange Golfk\xFCste, dahinter D\xFCnen bis zum Horizont. 20 Reiche.", "auch": "VAE Emirate Dubai" },
  { "id": "vnm", "name": "Vietnam", "kontinent": "Asien", "orte": 34, "text": "Lang und schmal: zwei Deltas, dazwischen K\xFCste und Berge. 34 Reiche." },
  { "id": "egy", "name": "\xC4gypten", "kontinent": "Afrika", "orte": 34, "text": "Der Nil durch die W\xFCste, dazu Delta und Sinai. 34 Reiche." },
  { "id": "dza", "name": "Algerien", "kontinent": "Afrika", "orte": 34, "text": "K\xFCste und Atlas im Norden, dann nur noch Sahara. 34 Reiche." },
  { "id": "ago", "name": "Angola", "kontinent": "Afrika", "orte": 33, "text": "Hochland und Savanne, Cabinda liegt getrennt im Norden. 33 Reiche." },
  { "id": "gnq", "name": "\xC4quatorialguinea", "kontinent": "Afrika", "orte": 19, "text": "Regenwald am Festland und die Vulkaninsel Bioko. 19 Reiche." },
  { "id": "eth", "name": "\xC4thiopien", "kontinent": "Afrika", "orte": 33, "text": "Zerkl\xFCftetes Hochland, im Osten weites Tiefland. 33 Reiche." },
  { "id": "ben", "name": "Benin", "kontinent": "Afrika", "orte": 21, "text": "Schmaler Streifen vom Golf von Guinea bis zum Niger. 21 Reiche." },
  { "id": "bwa", "name": "Botswana", "kontinent": "Afrika", "orte": 30, "text": "Die Kalahari im Westen, das Okavango-Delta im Norden. 30 Reiche." },
  { "id": "bfa", "name": "Burkina Faso", "kontinent": "Afrika", "orte": 34, "text": "Flache Savanne im Sahel, ohne Meer. 34 Reiche.", "auch": "Obervolta" },
  { "id": "bdi", "name": "Burundi", "kontinent": "Afrika", "orte": 17, "text": "Kleines Hochland am Tanganjikasee. 17 Reiche." },
  { "id": "dji", "name": "Dschibuti", "kontinent": "Afrika", "orte": 16, "text": "W\xFCste und karge Berge um eine tiefe Bucht. 16 Reiche." },
  { "id": "civ", "name": "Elfenbeink\xFCste", "kontinent": "Afrika", "orte": 34, "text": "Wald im S\xFCden, Savanne im Norden, gro\xDFe Stauseen. 34 Reiche.", "auch": "C\xF4te d\u2019Ivoire" },
  { "id": "eri", "name": "Eritrea", "kontinent": "Afrika", "orte": 13, "text": "Hochland, davor ein langer, hei\xDFer K\xFCstenstreifen. 13 Reiche." },
  { "id": "swz", "name": "Eswatini", "kontinent": "Afrika", "orte": 20, "text": "Kleines Land: Berge im Westen, Ebene im Osten. 20 Reiche.", "auch": "Swasiland" },
  { "id": "gab", "name": "Gabun", "kontinent": "Afrika", "orte": 29, "text": "Fast nur Regenwald, durchzogen vom Ogoou\xE9. 29 Reiche." },
  { "id": "gmb", "name": "Gambia", "kontinent": "Afrika", "orte": 19, "text": "Ein langer Schlauch beiderseits des Flusses. 19 Reiche.", "auch": "The Gambia" },
  { "id": "gha", "name": "Ghana", "kontinent": "Afrika", "orte": 26, "text": "Der riesige Voltasee trennt Ost und West. 26 Reiche." },
  { "id": "gin", "name": "Guinea", "kontinent": "Afrika", "orte": 34, "text": "Vom Atlantik \xFCber das Bergland Fouta Djallon in den Wald. 34 Reiche." },
  { "id": "gnb", "name": "Guinea-Bissau", "kontinent": "Afrika", "orte": 20, "text": "Zerlappte K\xFCste mit den Bissagos-Inseln davor. 20 Reiche." },
  { "id": "cmr", "name": "Kamerun", "kontinent": "Afrika", "orte": 34, "text": "Vulkane im Westen, Regenwald im S\xFCden, Sahel im Norden. 34 Reiche." },
  { "id": "cpv", "name": "Kap Verde", "kontinent": "Afrika", "orte": 18, "text": "Vulkaninseln im Halbkreis, weit drau\xDFen im Atlantik. 18 Reiche.", "auch": "Cabo Verde" },
  { "id": "ken", "name": "Kenia", "kontinent": "Afrika", "orte": 34, "text": "Das Rift Valley, trockener Norden und K\xFCste am Indischen Ozean. 34 Reiche." },
  { "id": "com", "name": "Komoren", "kontinent": "Afrika", "orte": 19, "text": "Drei Vulkaninseln zwischen Afrika und Madagaskar. 19 Reiche." },
  { "id": "cog", "name": "Republik Kongo", "kontinent": "Afrika", "orte": 27, "text": "Regenwald am Kongo mit schmalem Zugang zum Meer. 27 Reiche.", "auch": "Kongo Brazzaville" },
  { "id": "cod", "name": "Demokratische Republik Kongo", "kontinent": "Afrika", "orte": 34, "text": "Riesiger Regenwald im Bogen des Kongo. 34 Reiche.", "auch": "Kongo Kinshasa Zaire" },
  { "id": "lso", "name": "Lesotho", "kontinent": "Afrika", "orte": 17, "text": "K\xF6nigreich in den Bergen, ganz von S\xFCdafrika umgeben. 17 Reiche." },
  { "id": "lbr", "name": "Liberia", "kontinent": "Afrika", "orte": 27, "text": "Dichter Wald an der Atlantikk\xFCste. 27 Reiche." },
  { "id": "lby", "name": "Libyen", "kontinent": "Afrika", "orte": 34, "text": "St\xE4dte an der K\xFCste, dahinter die Sahara. 34 Reiche." },
  { "id": "mdg", "name": "Madagaskar", "kontinent": "Afrika", "orte": 34, "text": "Gro\xDFe Insel mit Hochland in der Mitte. 34 Reiche." },
  { "id": "mwi", "name": "Malawi", "kontinent": "Afrika", "orte": 30, "text": "Langes, schmales Land am Malawisee. 30 Reiche." },
  { "id": "mli", "name": "Mali", "kontinent": "Afrika", "orte": 32, "text": "Der Niger verbindet Savanne und Sahara. 32 Reiche." },
  { "id": "mar", "name": "Marokko", "kontinent": "Afrika", "orte": 30, "text": "Das Atlasgebirge trennt die K\xFCste von der W\xFCste. 30 Reiche." },
  { "id": "mrt", "name": "Mauretanien", "kontinent": "Afrika", "orte": 32, "text": "W\xFCste so weit das Auge reicht, wenige Orte am Rand. 32 Reiche." },
  { "id": "mus", "name": "Mauritius", "kontinent": "Afrika", "orte": 13, "text": "Eine Insel voller Felder mit Bergz\xFCgen am Rand. 13 Reiche." },
  { "id": "moz", "name": "Mosambik", "kontinent": "Afrika", "orte": 34, "text": "Lange K\xFCste am Indischen Ozean, geteilt vom Sambesi. 34 Reiche." },
  { "id": "nam", "name": "Namibia", "kontinent": "Afrika", "orte": 34, "text": "K\xFCstenw\xFCste, Hochland und der Caprivi-Zipfel. 34 Reiche." },
  { "id": "ner", "name": "Niger", "kontinent": "Afrika", "orte": 16, "text": "Sahara mit dem A\xEFr-Gebirge, im S\xFCden ein Streifen Savanne. 16 Reiche." },
  { "id": "nga", "name": "Nigeria", "kontinent": "Afrika", "orte": 34, "text": "Niger und Benue teilen das Land in drei Teile. 34 Reiche." },
  { "id": "rwa", "name": "Ruanda", "kontinent": "Afrika", "orte": 15, "text": "Land der tausend H\xFCgel, im Norden Vulkane. 15 Reiche." },
  { "id": "zmb", "name": "Sambia", "kontinent": "Afrika", "orte": 34, "text": "Hochebene am Sambesi, fast in zwei H\xE4lften geteilt. 34 Reiche." },
  { "id": "stp", "name": "S\xE3o Tom\xE9 und Pr\xEDncipe", "kontinent": "Afrika", "orte": 15, "text": "Zwei Vulkaninseln direkt am \xC4quator. 15 Reiche." },
  { "id": "sen", "name": "Senegal", "kontinent": "Afrika", "orte": 14, "text": "Sahel im Norden, die Casamance liegt hinter Gambia. 14 Reiche." },
  { "id": "syc", "name": "Seychellen", "kontinent": "Afrika", "orte": 22, "text": "Die inneren Inseln rund um Mah\xE9 und Praslin. 22 Reiche." },
  { "id": "sle", "name": "Sierra Leone", "kontinent": "Afrika", "orte": 20, "text": "Wald und Savanne hinter einer K\xFCste voller Buchten. 20 Reiche." },
  { "id": "zwe", "name": "Simbabwe", "kontinent": "Afrika", "orte": 27, "text": "Offenes Hochland zwischen Sambesi und Limpopo. 27 Reiche." },
  { "id": "som", "name": "Somalia", "kontinent": "Afrika", "orte": 34, "text": "Das Horn von Afrika mit der l\xE4ngsten K\xFCste des Kontinents. 34 Reiche." },
  { "id": "zaf", "name": "S\xFCdafrika", "kontinent": "Afrika", "orte": 34, "text": "Hochland, Drakensberge und das Kap, mittendrin fehlt Lesotho. 34 Reiche." },
  { "id": "sdn", "name": "Sudan", "kontinent": "Afrika", "orte": 34, "text": "Blauer und Wei\xDFer Nil vereinen sich mitten in der W\xFCste. 34 Reiche." },
  { "id": "sds", "name": "S\xFCdsudan", "kontinent": "Afrika", "orte": 24, "text": "Savanne und S\xFCmpfe am Wei\xDFen Nil. 24 Reiche." },
  { "id": "tza", "name": "Tansania", "kontinent": "Afrika", "orte": 34, "text": "Gro\xDFe Seen, der Kilimandscharo und die Insel Sansibar. 34 Reiche." },
  { "id": "tgo", "name": "Togo", "kontinent": "Afrika", "orte": 19, "text": "Ganz schmal vom Meer bis in die Savanne. 19 Reiche." },
  { "id": "tcd", "name": "Tschad", "kontinent": "Afrika", "orte": 34, "text": "S\xFCden mit Savanne, Norden mit W\xFCste und Tibesti-Gebirge. 34 Reiche." },
  { "id": "tun", "name": "Tunesien", "kontinent": "Afrika", "orte": 27, "text": "Gr\xFCner Norden, W\xFCste im S\xFCden, dazu die Insel Djerba. 27 Reiche." },
  { "id": "uga", "name": "Uganda", "kontinent": "Afrika", "orte": 34, "text": "Gr\xFCnes Hochland zwischen gro\xDFen Seen. 34 Reiche." },
  { "id": "caf", "name": "Zentralafrikanische Republik", "kontinent": "Afrika", "orte": 34, "text": "Wald und Savanne im Herzen Afrikas. 34 Reiche.", "auch": "ZAR" },
  { "id": "atg", "name": "Antigua und Barbuda", "kontinent": "Nordamerika", "orte": 17, "text": "Zwei Inseln, dazwischen offenes Meer. 17 Reiche." },
  { "id": "bhs", "name": "Bahamas", "kontinent": "Nordamerika", "orte": 30, "text": "Lange Kette flacher Inseln, ideal f\xFCr Flotten. 30 Reiche." },
  { "id": "brb", "name": "Barbados", "kontinent": "Nordamerika", "orte": 17, "text": "Eine einzelne kleine Insel: Hier gibt es kein Ausweichen. 17 Reiche." },
  { "id": "blz", "name": "Belize", "kontinent": "Nordamerika", "orte": 13, "text": "K\xFCstenwald, Maya Mountains und Riffinseln. 13 Reiche." },
  { "id": "cri", "name": "Costa Rica", "kontinent": "Nordamerika", "orte": 15, "text": "Vulkankette zwischen zwei Ozeanen. 15 Reiche." },
  { "id": "dma", "name": "Dominica", "kontinent": "Nordamerika", "orte": 19, "text": "Steile Vulkaninsel, die besten Pl\xE4tze liegen an der K\xFCste. 19 Reiche." },
  { "id": "dom", "name": "Dominikanische Republik", "kontinent": "Nordamerika", "orte": 34, "text": "Hohe Berge im Westen, Ebene im Osten. 34 Reiche." },
  { "id": "slv", "name": "El Salvador", "kontinent": "Nordamerika", "orte": 18, "text": "Kleines Land der Vulkane am Pazifik. 18 Reiche." },
  { "id": "grd", "name": "Grenada", "kontinent": "Nordamerika", "orte": 18, "text": "Bergige Insel, im Norden liegt Carriacou. 18 Reiche." },
  { "id": "gtm", "name": "Guatemala", "kontinent": "Nordamerika", "orte": 31, "text": "Hochland im S\xFCden, flacher Pet\xE9n im Norden. 31 Reiche." },
  { "id": "hti", "name": "Haiti", "kontinent": "Nordamerika", "orte": 19, "text": "Zwei Halbinseln um eine gro\xDFe Bucht. 19 Reiche." },
  { "id": "hnd", "name": "Honduras", "kontinent": "Nordamerika", "orte": 28, "text": "Viel Bergland, im Osten das flache Mosquitia. 28 Reiche." },
  { "id": "jam", "name": "Jamaika", "kontinent": "Nordamerika", "orte": 22, "text": "Insel mit den Blue Mountains im Osten. 22 Reiche." },
  { "id": "can", "name": "Kanada", "kontinent": "Nordamerika", "orte": 46, "text": "Rocky Mountains, Hudson Bay und die Inseln der Arktis. 46 Reiche." },
  { "id": "cub", "name": "Kuba", "kontinent": "Nordamerika", "orte": 28, "text": "Lange, schmale Insel mit Bergen im Osten. 28 Reiche." },
  { "id": "mex", "name": "Mexiko", "kontinent": "Nordamerika", "orte": 34, "text": "Hochland zwischen zwei Gebirgsketten, dazu zwei Halbinseln. 34 Reiche." },
  { "id": "nic", "name": "Nicaragua", "kontinent": "Nordamerika", "orte": 26, "text": "Gro\xDFe Seen im Westen, Tiefland an der Karibik. 26 Reiche." },
  { "id": "pan", "name": "Panama", "kontinent": "Nordamerika", "orte": 23, "text": "Schmale Landbr\xFCcke: Wer die Mitte h\xE4lt, trennt alle anderen. 23 Reiche." },
  { "id": "kna", "name": "St. Kitts und Nevis", "kontinent": "Nordamerika", "orte": 19, "text": "Zwei Vulkaninseln, nur durch eine Meerenge getrennt. 19 Reiche.", "auch": "Sankt Saint" },
  { "id": "lca", "name": "St. Lucia", "kontinent": "Nordamerika", "orte": 16, "text": "Bergige Insel, ber\xFChmt f\xFCr ihre zwei Felskegel. 16 Reiche.", "auch": "Sankt Saint" },
  { "id": "vct", "name": "St. Vincent und die Grenadinen", "kontinent": "Nordamerika", "orte": 19, "text": "Eine gro\xDFe Insel und eine Kette kleiner im S\xFCden. 19 Reiche.", "auch": "Sankt Saint" },
  { "id": "tto", "name": "Trinidad und Tobago", "kontinent": "Nordamerika", "orte": 15, "text": "Gro\xDFe Insel im S\xFCden, kleine im Nordosten. 15 Reiche." },
  { "id": "usa", "name": "USA", "kontinent": "Nordamerika", "orte": 46, "text": "Von K\xFCste zu K\xFCste: Rocky Mountains, Pr\xE4rie und Appalachen. 46 Reiche.", "auch": "Vereinigte Staaten Amerika" },
  { "id": "arg", "name": "Argentinien", "kontinent": "S\xFCdamerika", "orte": 34, "text": "Von den Anden \xFCber die Pampa bis nach Feuerland. 34 Reiche." },
  { "id": "bol", "name": "Bolivien", "kontinent": "S\xFCdamerika", "orte": 33, "text": "Hochland der Anden im Westen, Tiefland im Osten. 33 Reiche." },
  { "id": "bra", "name": "Brasilien", "kontinent": "S\xFCdamerika", "orte": 46, "text": "Der Amazonas im Norden, Hochland und lange K\xFCste im S\xFCden. 46 Reiche." },
  { "id": "ecu", "name": "Ecuador", "kontinent": "S\xFCdamerika", "orte": 34, "text": "K\xFCste, Anden, Regenwald: drei Streifen nebeneinander. 34 Reiche." },
  { "id": "guy", "name": "Guyana", "kontinent": "S\xFCdamerika", "orte": 18, "text": "Regenwald und Savanne hinter einer schmalen K\xFCste. 18 Reiche." },
  { "id": "col", "name": "Kolumbien", "kontinent": "S\xFCdamerika", "orte": 34, "text": "Drei Andenketten, dahinter Grasland und Regenwald. 34 Reiche." },
  { "id": "pry", "name": "Paraguay", "kontinent": "S\xFCdamerika", "orte": 34, "text": "Der Fluss trennt den trockenen Chaco vom gr\xFCnen Osten. 34 Reiche." },
  { "id": "per", "name": "Peru", "kontinent": "S\xFCdamerika", "orte": 34, "text": "Schmale K\xFCste, gewaltige Anden, weiter Regenwald. 34 Reiche." },
  { "id": "sur", "name": "Suriname", "kontinent": "S\xFCdamerika", "orte": 17, "text": "Dichter Regenwald, die Orte liegen an der K\xFCste. 17 Reiche." },
  { "id": "ury", "name": "Uruguay", "kontinent": "S\xFCdamerika", "orte": 34, "text": "Offenes Grasland fast ohne Hindernisse. 34 Reiche." },
  { "id": "ven", "name": "Venezuela", "kontinent": "S\xFCdamerika", "orte": 34, "text": "Anden, die Ebene am Orinoco und das Hochland von Guayana. 34 Reiche." },
  { "id": "aus", "name": "Australien", "kontinent": "Ozeanien", "orte": 40, "text": "Trockenes Inneres, die besten Pl\xE4tze liegen am Rand. 40 Reiche." },
  { "id": "fji", "name": "Fidschi", "kontinent": "Ozeanien", "orte": 20, "text": "Zwei gro\xDFe Inseln, viele kleine drumherum. 20 Reiche." },
  { "id": "kir", "name": "Kiribati", "kontinent": "Ozeanien", "orte": 19, "text": "Die Gilbertinseln: eine Kette von Atollen, gr\xF6\xDFer als in echt. 19 Reiche.", "auch": "Gilbertinseln" },
  { "id": "mhl", "name": "Marshallinseln", "kontinent": "Ozeanien", "orte": 19, "text": "Verstreute Atolle, gr\xF6\xDFer als in echt \u2013 alles h\xE4ngt an Schiffen. 19 Reiche." },
  { "id": "fsm", "name": "Mikronesien", "kontinent": "Ozeanien", "orte": 15, "text": "Wenige Inseln, weit verstreut im Pazifik und gr\xF6\xDFer als in echt. 15 Reiche.", "auch": "F\xF6derierte Staaten Micronesia" },
  { "id": "nru", "name": "Nauru", "kontinent": "Ozeanien", "orte": 14, "text": "Eine winzige runde Insel, Bezirk gegen Bezirk. 14 Reiche." },
  { "id": "nzl", "name": "Neuseeland", "kontinent": "Ozeanien", "orte": 34, "text": "Zwei gro\xDFe Inseln, auf der s\xFCdlichen die Neuseel\xE4ndischen Alpen. 34 Reiche." },
  { "id": "plw", "name": "Palau", "kontinent": "Ozeanien", "orte": 14, "text": "Die Hauptinsel Babeldaob und kleine Inseln im S\xFCden. 14 Reiche." },
  { "id": "png", "name": "Papua-Neuguinea", "kontinent": "Ozeanien", "orte": 34, "text": "Hohes Bergland im Regenwald, dazu ein Bogen gro\xDFer Inseln. 34 Reiche." },
  { "id": "slb", "name": "Salomonen", "kontinent": "Ozeanien", "orte": 18, "text": "Doppelte Inselkette im Pazifik. 18 Reiche." },
  { "id": "wsm", "name": "Samoa", "kontinent": "Ozeanien", "orte": 12, "text": "Zwei Vulkaninseln, eine Meerenge dazwischen. 12 Reiche." },
  { "id": "ton", "name": "Tonga", "kontinent": "Ozeanien", "orte": 20, "text": "Drei Inselgruppen, gr\xF6\xDFer als in echt, von S\xFCd nach Nord. 20 Reiche." },
  { "id": "tuv", "name": "Tuvalu", "kontinent": "Ozeanien", "orte": 16, "text": "Neun winzige Atolle, gr\xF6\xDFer als in echt. 16 Reiche." },
  { "id": "vut", "name": "Vanuatu", "kontinent": "Ozeanien", "orte": 20, "text": "Lange Kette bergiger Inseln. 20 Reiche." }
];

// src/game/sim/maps.ts
function isArena(id) {
  return ARENA_IDS.includes(id ?? "");
}
var MAPS = /* @__PURE__ */ new Map([["europe:1", { MAP_W, MAP_H, MAP_SITES, MAP_DATA }]]);
function registerMap(scale, m, id = "europe") {
  MAPS.set(id + ":" + scale, m);
}
function registerRelief(scale, r, id) {
  const m = MAPS.get(id + ":" + scale);
  if (m) MAPS.set(id + ":" + scale, { ...m, ...r });
  for (const [z, von] of Object.entries(ZWILLING)) if (von === id) registerRelief(scale, r, z);
}
var ZWILLING = { globus: "world", gegenglobus: "gegenwelt" };
function mapSiteCount(id) {
  return MAPS.get(id + ":1")?.MAP_SITES.length ?? LAENDER.find((l) => l.id === id)?.orte ?? 0;
}
function arenaBeiBedarf(id) {
  let m = null;
  const da = () => m ??= buildArena(id);
  return {
    get MAP_W() {
      return da().MAP_W;
    },
    get MAP_H() {
      return da().MAP_H;
    },
    get MAP_SITES() {
      return da().MAP_SITES;
    },
    get MAP_DATA() {
      return da().MAP_DATA;
    },
    get MAP_VOID() {
      return da().MAP_VOID;
    },
    get arena() {
      return da().arena;
    }
  };
}
for (const id of ARENA_IDS) registerMap(1, arenaBeiBedarf(id), id);
registerMap(1, buildLernkarte(), "lernen");
registerMap(1, grenzland, "grenzland");
function hasRelief(id, scale = 1) {
  const m = MAPS.get(id + ":" + scale);
  return !!(m?.MAP_DATA_RELIEF && m.MAP_VOID_RELIEF);
}
var unpack = (b644) => inflateSync(typeof atob === "function" ? Uint8Array.from(atob(b644), (c) => c.charCodeAt(0)) : new Uint8Array(globalThis.Buffer.from(b644, "base64")));
var decoded = /* @__PURE__ */ new Map();
function loadTerrain(map = "europe:1", relief = false) {
  const key = relief ? map + ":relief" : map;
  let d = decoded.get(key);
  if (!d) {
    const m = MAPS.get(map);
    d = unpack(relief ? m.MAP_DATA_RELIEF : m.MAP_DATA);
    for (const k of [...decoded.keys()]) if (k !== "europe:1") decoded.delete(k);
    decoded.set(key, d);
  }
  return d;
}

// src/game/sim/arena.ts
var arena_exports = {};
__export(arena_exports, {
  beyondLine: () => beyondLine,
  buildable: () => buildable,
  cellFlightBlocked: () => cellFlightBlocked,
  declareWinner: () => declareWinner,
  flagZone: () => flagZone,
  flightBlocked: () => flightBlocked,
  holdsTowers: () => holdsTowers,
  omniCost: () => omniCost,
  setupArena: () => setupArena,
  stepFlags: () => stepFlags,
  stepTowers: () => stepTowers,
  towerFires: () => towerFires,
  weaponCost: () => weaponCost
});

// src/game/sim/rechnen.ts
function hypot(a, b) {
  const x2 = Math.abs(a), y = Math.abs(b), m = x2 > y ? x2 : y;
  if (!m) return 0;
  const p = x2 / m, q = y / m;
  return Math.sqrt(p * p + q * q) * m;
}
var kSin = (x2, y) => {
  const z = x2 * x2, v = z * x2;
  const r = 0.00833333333332249 + z * (-1984126982985795e-19 + z * (27557313707070068e-22 + z * (-25050760253406863e-24 + z * 158969099521155e-24)));
  return x2 - (z * (0.5 * y - v * r) - y - v * -0.16666666666666632);
};
var kCos = (x2, y) => {
  const z = x2 * x2, w = z * z, hz = 0.5 * z, o = 1 - hz;
  const r = z * (0.0416666666666666 + z * (-0.001388888888887411 + z * 2480158728947673e-20)) + w * w * (-27557314351390663e-23 + z * (2087572321298175e-24 + z * -11359647557788195e-27));
  return o + (1 - o - hz + (z * r - x2 * y));
};
var teil = (x2) => {
  const n = Math.round(x2 * 0.6366197723675814), r = x2 - n * 1.5707963267341256, w = n * 6077100506506192e-26, y = r - w;
  return [n & 3, y, r - y - w];
};
function sin(x2) {
  const [q, a, b] = teil(x2);
  return q === 0 ? kSin(a, b) : q === 1 ? kCos(a, b) : q === 2 ? -kSin(a, b) : -kCos(a, b);
}
function cos(x2) {
  const [q, a, b] = teil(x2);
  return q === 0 ? kCos(a, b) : q === 1 ? -kSin(a, b) : q === 2 ? -kCos(a, b) : kSin(a, b);
}
var ATAN = [
  0.3333333333333293,
  -0.19999999999876483,
  0.14285714272503466,
  -0.11111110405462356,
  0.09090887133436507,
  -0.0769187620504483,
  0.06661073137387531,
  -0.058335701337905735,
  0.049768779946159324,
  -0.036531572744216916,
  0.016285820115365782
];
var kAtan = (t) => {
  const z = t * t;
  let r = 0;
  for (let k = ATAN.length - 1; k >= 0; k--) r = ATAN[k] + z * r;
  return t - t * z * r;
};
function atan2(y, x2) {
  const a = Math.abs(x2), b = Math.abs(y), steil = b > a, t = steil ? a / b : a ? b / a : 0;
  let w = t > 0.4142 ? 0.7853981633974483 + kAtan((t - 1) / (t + 1)) : kAtan(t);
  if (steil) w = 1.5707963267948966 - w;
  if (x2 < 0) w = Math.PI - w;
  return y < 0 ? -w : w;
}
function hoch(x2, p) {
  let k = 0;
  while (x2 > 1.4142135623730951) {
    x2 *= 0.5;
    k++;
  }
  while (x2 < 0.7071067811865476) {
    x2 *= 2;
    k--;
  }
  const s = (x2 - 1) / (x2 + 1), z = s * s;
  let l = 0;
  for (let n = 21; n >= 1; n -= 2) l = l * z + 1 / n;
  const w = p * (2 * s * l + k * 0.6931471805599453), m = Math.round(w / 0.6931471805599453), r = w - m * 0.6931471805599453;
  let e = 1;
  for (let n = 16; n >= 1; n--) e = 1 + e * r / n;
  for (let i2 = 0; i2 < m; i2++) e *= 2;
  for (let i2 = 0; i2 > m; i2--) e *= 0.5;
  return e;
}
var quad = (x2) => x2 * x2;

// src/game/sim/arena.ts
function setupArena(starts) {
  const a = this.arena, W = this.W;
  this.towers = a.towers.map((t) => ({ ...t, owner: 0, claimant: 0, hold: 0 }));
  this.towerRings = a.towers.map((t) => {
    const ring2 = [], r0 = t.r * t.r, r1 = (t.r + 3) * (t.r + 3);
    for (let i2 = 0; i2 < this.N; i2++) {
      const dx = i2 % W - (W - 1) / 2, dy = Math.floor(i2 / W) - t.y, d = dx * dx + dy * dy;
      if (d > r0 && d <= r1 && this.terrain[i2] !== T_WATER) ring2.push(i2);
    }
    return ring2;
  });
  const players = this.players.slice(1, 3);
  if (!players.length) return;
  const flip = this.rng() < 0.5 ? 1 : 0;
  players.forEach((p, i2) => {
    const s = starts[(i2 + flip) % 2];
    this.spawn(p.id, s.y * W + s.x);
    this.flags.push({ cell: s.y * W + s.x, player: p.id });
  });
  this.phase = "play";
}
function stepTowers() {
  for (let k = 0; k < this.towers.length; k++) {
    const t = this.towers[k], ring2 = this.towerRings[k];
    let who = ring2.length ? this.owner[ring2[0]] : 0;
    for (let i2 = 1; who && i2 < ring2.length; i2++) if (this.owner[ring2[i2]] !== who) who = 0;
    if (!who || who === t.owner) {
      t.claimant = 0;
      t.hold = 0;
      continue;
    }
    if (who !== t.claimant) {
      t.claimant = who;
      t.hold = 0;
    }
    if (++t.hold < TOWER_HOLD) continue;
    this.events.push({ kind: "tower", player: who, from: t.owner, tower: k });
    t.owner = who;
    t.claimant = 0;
    t.hold = 0;
  }
}
function holdsTowers(pid) {
  return this.towers.length > 0 && this.towers.every((t) => t.owner === pid);
}
function flagZone() {
  return this.arena?.airOnly ? FLAG_ZONE_SKY : FLAG_ZONE;
}
function flightBlocked(pid, x2, y) {
  const a = this.arena;
  if (!a || !pid) return false;
  const home = this.flags.find((f) => f.player === pid);
  if (!home) return false;
  if (this.holdsTowers(pid)) {
    const r = this.flagZone(), W = this.W;
    return this.flags.some((f) => f.player !== pid && quad(x2 - f.cell % W) + quad(y - Math.floor(f.cell / W)) <= r * r);
  }
  if (a.freeRadius && this.towers.some((t) => quad(x2 - (this.W - 1) / 2) + quad(y - t.y) <= quad(a.freeRadius))) return false;
  return this.beyondLine(pid, x2);
}
function beyondLine(pid, x2) {
  const home = this.flags.find((f) => f.player === pid);
  if (!home) return false;
  const mid = (this.W - 1) / 2;
  return (home.cell % this.W < this.W / 2 ? x2 - mid : mid - x2) >= -MID_ZONE;
}
function cellFlightBlocked(pid, to) {
  return this.flightBlocked(pid, to % this.W, Math.floor(to / this.W));
}
function towerFires(pid, tx, ty, x2, y) {
  if (!this.flightBlocked(pid, tx, ty)) return -1;
  if (this.holdsTowers(pid)) return this.flightBlocked(pid, x2, y) ? 2 : -1;
  return this.beyondLine(pid, x2) ? y < (this.H - 1) / 2 ? 0 : 1 : -1;
}
function stepFlags() {
  if (this.phase !== "play") return;
  for (const f of this.flags) {
    const who = this.owner[f.cell];
    if (!who || who === f.player) continue;
    this.events.push({ kind: "flag", player: who, from: f.player });
    this.declareWinner(who);
    return;
  }
}
function declareWinner(pid) {
  this.phase = "over";
  this.winner = pid;
  this.spectate = false;
  this.decided = true;
  if (this.options.mp) this.events.push({ kind: "victory", player: pid });
  else this.events.push(this.hasWon(this.human) ? { kind: "victory", player: this.human } : { kind: "defeat", player: this.human });
}
function weaponCost(type) {
  return Math.round(WEAPONS[type].cost * this.priceFactor);
}
function omniCost() {
  return Math.round(this.rules.omni * this.priceFactor);
}
function buildable(type) {
  if (this.lern) return type === "port";
  if (this.arena && ARENA_BANNED.includes(type)) return false;
  if (type === "airport" && this.arena?.airOnly) return true;
  return ruleBuildable(this.rules, type);
}

// src/game/sim/parts.ts
var parts_exports = {};
__export(parts_exports, {
  advanceParts: () => advanceParts,
  commitParts: () => commitParts,
  finishParts: () => finishParts,
  landOf: () => landOf,
  mainPart: () => mainPart,
  startParts: () => startParts,
  warmUp: () => warmUp
});
function mainPart(pid, maxAgeMs = 1500) {
  if (this.partsVer !== this.ownerVersion) {
    if (maxAgeMs === 0) this.finishParts();
    else if (!this.partsJob && performance.now() - this.partsAt >= maxAgeMs) this.startParts();
  }
  return this.parts[pid] ?? null;
}
function warmUp() {
  this.sea();
  this.peakMask();
  this.partsAt = 0;
  this.advanceParts(400);
}
function advanceParts(ms) {
  if (!this.partsJob) {
    if (this.partsVer === this.ownerVersion || performance.now() - this.partsAt < 1500) return;
    this.startParts();
  }
  const end = performance.now() + ms;
  while (this.partsJob && performance.now() < end) {
    if (this.partsJob.next().done) this.commitParts();
  }
}
function startParts() {
  this.partsJobVer = this.ownerVersion;
  this.partsJob = this.partsGen();
}
function finishParts() {
  if (!this.partsJob) this.startParts();
  while (this.partsJob && !this.partsJob.next().done) {
  }
  this.commitParts();
}
function commitParts() {
  this.partsJob = null;
  this.parts = this.partsResult;
  this.partsVer = this.partsJobVer;
  this.partsAt = performance.now();
}
function landOf(i2, p, sid) {
  return this.owner[i2] === p && this.stamp[i2] !== sid && (this.terrain[i2] & RIVER_BIT) === 0;
}

// src/game/sim/attacks.ts
var attacks_exports = {};
__export(attacks_exports, {
  advanceAttack: () => advanceAttack,
  aimAttack: () => aimAttack,
  bordersAcrossRiver: () => bordersAcrossRiver,
  bordersOn: () => bordersOn,
  capture: () => capture,
  cellCost: () => cellCost,
  clickCrossesRiver: () => clickCrossesRiver,
  findGaps: () => findGaps,
  fortBonus: () => fortBonus,
  launchAttack: () => launchAttack,
  omniAttack: () => omniAttack,
  orderAttack: () => orderAttack,
  retreat: () => retreat,
  staysOnLandmass: () => staysOnLandmass,
  updateFront: () => updateFront
});
function fortBonus(cell, owner) {
  const x2 = cell % this.W, y = cell / this.W | 0;
  for (const b of this.buildings.values()) {
    if (b.type !== "fort" || b.owner !== owner) continue;
    const L = this.typeLevel(owner, "fort"), r = 30 + 5 * (L - 1);
    const dx = this.dX(b.cell % this.W - x2), dy = (b.cell / this.W | 0) - y;
    if (dx * dx + dy * dy <= r * r * this.cellArea) return (2.2 + 0.3 * (L - 1)) * ((b.alarmUntil ?? 0) > this.tick ? 2 : 1);
  }
  return 1;
}
function staysOnLandmass(pid) {
  return this.options.mp ? !this.players[pid].isBot : pid === this.human;
}
function bordersOn(pid, target, mass) {
  for (const c of this.players[pid].border) {
    if (this.landmass[c] !== mass) continue;
    for (const j of this.neighbors4(c)) if (j >= 0 && this.owner[j] === target && this.terrain[j] !== T_WATER && !(this.terrain[j] & RIVER_BIT)) return true;
  }
  return false;
}
function orderAttack(pid, cell, ratio, everywhere = false) {
  const p = this.players[pid];
  if (!p.alive || !this.running || !this.isLand(cell)) return "none";
  const target = this.owner[cell];
  if (target === pid) return "none";
  if (target && this.isAllied(pid, target)) return "ally";
  const r = ratio ?? p.attackRatio;
  const troops = Math.floor(p.troops * r);
  if (troops < 1) return "none";
  const mass = this.landmass[cell];
  let sameMass = false;
  for (const c of p.border) if (this.landmass[c] === mass) {
    sameMass = true;
    break;
  }
  const area = !everywhere && this.staysOnLandmass(pid) ? cell : -1;
  if (sameMass && (area >= 0 ? this.bordersOn(pid, target, mass) : this.borders(pid, target)) && !this.clickCrossesRiver(pid, cell, area)) {
    p.troops -= troops;
    this.launchAttack(pid, target, troops, -1, false, cell, area);
    return "land";
  }
  return this.launchBoat(pid, cell, troops) ? "boat" : "none";
}
function omniAttack(pid) {
  const p = this.players[pid];
  if (this.arena || this.lern || !this.rules.omni || !p.alive || !this.running || p.gold < this.omniCost()) return 0;
  const hostile = (o) => o !== pid && (o === 0 || !this.isAllied(pid, o));
  const fronts = /* @__PURE__ */ new Map();
  const myMasses = /* @__PURE__ */ new Set();
  for (const c of p.border) {
    myMasses.add(this.landmass[c]);
    for (const j of this.neighbors4(c)) {
      if (j < 0 || this.terrain[j] === T_WATER || this.isRiver(j)) continue;
      const o = this.owner[j];
      if (o === pid || !hostile(o) || fronts.has(o)) continue;
      fronts.set(o, j);
    }
  }
  const seaTargets = /* @__PURE__ */ new Map();
  const reachedByLand = new Set(fronts.keys());
  const massSize = /* @__PURE__ */ new Map();
  for (let i2 = 0; i2 < this.N; i2++) {
    if (!this.coastal[i2] || this.isRiver(i2)) continue;
    const o = this.owner[i2];
    if (o === pid || !hostile(o)) continue;
    const m = this.landmass[i2];
    massSize.set(m, (massSize.get(m) ?? 0) + 1);
    if (myMasses.has(m) && reachedByLand.has(o)) continue;
    const cur = seaTargets.get(m);
    if (cur === void 0 || this.owner[cur] === 0 && o !== 0) seaTargets.set(m, i2);
  }
  const targets = fronts.size + seaTargets.size;
  if (!targets) return 0;
  p.gold -= this.omniCost();
  const perOwner = /* @__PURE__ */ new Map();
  for (const o of fronts.keys()) perOwner.set(o, (perOwner.get(o) ?? 0) + 1);
  for (const c of seaTargets.values()) {
    const o = this.owner[c];
    perOwner.set(o, (perOwner.get(o) ?? 0) + 1);
  }
  const weight = (o, cell) => o ? 800 + this.players[o].troops / perOwner.get(o) : 400 + (massSize.get(this.landmass[cell]) ?? 1) * 20;
  const list = [];
  for (const [o, cell] of fronts) list.push({ cell, boat: false, w: weight(o, cell) });
  for (const cell of seaTargets.values()) list.push({ cell, boat: true, w: weight(this.owner[cell], cell) });
  const total = list.reduce((a, t) => a + t.w, 0);
  const army = p.troops * 0.95;
  for (const t of list) {
    const troops = Math.floor(army * (t.w / total));
    if (troops < 1) continue;
    if (t.boat) this.launchBoat(pid, t.cell, troops, true);
    else if (p.troops > 0) this.orderAttack(pid, t.cell, Math.min(1, troops / p.troops), true);
  }
  return targets;
}
function bordersAcrossRiver(pid, target) {
  for (const c of this.players[pid].border) for (const j of this.neighbors4(c)) {
    if (j < 0 || !(this.terrain[j] & RIVER_BIT)) continue;
    for (const k of this.neighbors4(j)) if (k >= 0 && this.owner[k] === target && this.terrain[k] !== T_WATER && !(this.terrain[k] & RIVER_BIT)) return true;
  }
  return false;
}
function clickCrossesRiver(pid, cell, area = -1) {
  if (this.isRiver(cell)) return true;
  const p = this.players[pid];
  const x1 = cell % this.W, y1 = cell / this.W | 0;
  let best = -1, bd = Infinity;
  for (const c of p.border) {
    if (area >= 0 && this.landmass[c] !== this.landmass[area]) continue;
    const dx2 = this.dX(c % this.W - x1), dy2 = (c / this.W | 0) - y1, d = dx2 * dx2 + dy2 * dy2;
    if (d < bd) {
      bd = d;
      best = c;
    }
  }
  if (best < 0) return false;
  let x2 = best % this.W, y = best / this.W | 0;
  const weg = this.dX(x1 - x2), dx = Math.abs(weg), dy = -Math.abs(y1 - y), sx = weg > 0 ? 1 : -1, sy = y < y1 ? 1 : -1;
  let err2 = dx + dy;
  for (let k = 0; k < 4e3 * this.scale; k++) {
    x2 = this.wickel(x2);
    const i2 = y * this.W + x2;
    if (this.isRiver(i2) && this.owner[i2] !== pid) return true;
    if (x2 === x1 && y === y1) break;
    const e2 = 2 * err2;
    if (e2 >= dy) {
      err2 += dy;
      x2 += sx;
    }
    if (e2 <= dx) {
      err2 += dx;
      y += sy;
    }
  }
  return false;
}
function aimAttack(pid, target, cell, beachhead, area = -1) {
  const W = this.W, p = this.players[pid];
  if (this.options.directed === false) return { ax: 0, ay: 0, dx: 0, dy: 0 };
  const tx = cell % W + 0.5, ty = (cell / W | 0) + 0.5;
  let ax = tx, ay = ty;
  if (beachhead >= 0) {
    ax = beachhead % W + 0.5;
    ay = (beachhead / W | 0) + 0.5;
  } else {
    let bd = Infinity;
    for (const c of p.border) {
      if (area >= 0 && this.landmass[c] !== this.landmass[area]) continue;
      const x2 = c % W + 0.5, y = (c / W | 0) + 0.5, d = quad(this.dX(x2 - tx)) + quad(y - ty);
      if (d >= bd) continue;
      let touches = false;
      for (const j of this.neighbors4(c)) if (j >= 0 && this.owner[j] === target && this.terrain[j] !== T_WATER) {
        touches = true;
        break;
      }
      if (touches) {
        bd = d;
        ax = x2;
        ay = y;
      }
    }
  }
  let dx = this.dX(tx - ax), dy = ty - ay;
  if (dx * dx + dy * dy < quad(6 * this.scale)) {
    if (beachhead >= 0) {
      const t = this.players[target];
      if (target && t.territory) {
        dx = this.dX(this.mitteX(t) + 0.5 - ax);
        dy = t.sumY / t.territory + 0.5 - ay;
      } else {
        dx = 0;
        dy = 0;
        const r = 4 * this.scale;
        for (let oy = -r; oy <= r; oy++) for (let ox = -r; ox <= r; ox++) {
          const i2 = this.feld(Math.floor(ax) + ox, Math.floor(ay) + oy);
          if (i2 < 0) continue;
          if (this.terrain[i2] !== T_WATER) {
            dx += ox;
            dy += oy;
          }
        }
      }
    } else if (p.territory) {
      dx = this.dX(tx - (this.mitteX(p) + 0.5));
      dy = ty - (p.sumY / p.territory + 0.5);
    }
  }
  const len = hypot(dx, dy);
  if (len < 1e-6) return { ax, ay, dx: 0, dy: 0 };
  return { ax, ay, dx: dx / len, dy: dy / len };
}
function launchAttack(pid, target, troops, beachhead, crossRivers = false, cell = -1, area = -1) {
  if (beachhead >= 0 && this.staysOnLandmass(pid)) area = beachhead;
  const aim = this.aimAttack(pid, target, cell >= 0 ? cell : beachhead, beachhead, area);
  const near2 = 40 * this.scale;
  const existing = this.attacks.find((a) => a.attacker === pid && a.target === target && a.beachhead < 0 && beachhead < 0 && (a.area === void 0 ? area < 0 : area >= 0 && this.landmass[a.area] === this.landmass[area]) && (this.options.directed === false || quad(this.dX(a.ax - aim.ax)) + quad(a.ay - aim.ay) < near2 * near2));
  if (existing) {
    existing.troops += troops;
    existing.crossRivers = existing.crossRivers || crossRivers;
    Object.assign(existing, aim);
    return;
  }
  if (target) {
    for (const a of this.attacks) {
      if (a.attacker === target && a.target === pid && troops > 0) {
        const m = Math.min(a.troops, troops);
        a.troops -= m;
        troops -= m;
      }
    }
    if (troops <= 0) return;
    this.events.push({ kind: "attacked", attacker: pid, target });
  }
  this.attacks.push({ id: this.nextAttackId++, attacker: pid, target, troops, beachhead, fx: -1, fy: -1, crossRivers, ...aim, bridge: /* @__PURE__ */ new Set(), gaps: [], gapsAt: -1e3, ...area >= 0 ? { area } : {} });
}
function cellCost(cell, attacker, target) {
  const base = this.terrainCost(cell);
  if (!target) return 2.5 / this.cellArea * base;
  const d = this.players[target];
  const density = d.territory ? d.troops / d.territory : 0;
  return (1.5 / this.cellArea + density * 1.25 * this.rules.defense) * base * this.fortBonus(cell, target);
}
function capture(cell, attacker, target) {
  if (this.terrain[cell] & RIVER_BIT) return;
  if (target) {
    const d = this.players[target];
    const density = d.territory ? d.troops / d.territory : 0;
    d.troops = Math.max(0, d.troops - density);
  }
  this.setOwner(cell, attacker);
}
function advanceAttack(a) {
  const p = this.players[a.attacker];
  const finish = () => {
    if (a.troops >= 1 && p.alive) p.troops += a.troops;
    a.troops = 0;
  };
  if (!p.alive) {
    a.troops = 0;
    return;
  }
  if (a.target && !this.players[a.target].alive) {
    finish();
    return;
  }
  let id = ++this.stampId;
  const cand = this.attackCand;
  cand.length = 0;
  const weight = this.attackWeight;
  weight.length = 0;
  let useCone = a.dx !== 0 || a.dy !== 0;
  const W = this.W, N = this.N, r0 = 10 * this.scale, r0q = r0 * r0;
  const T = this.terrain, O = this.owner, stamp = this.stamp, target = a.target, me = a.attacker;
  const L = this.landmass, mass = a.area === void 0 ? -1 : L[a.area];
  const ax = a.ax, ay = a.ay, adx = a.dx, ady = a.dy, rund = this.rund;
  const isLandFor = (k) => O[k] === target && T[k] !== T_WATER && !(T[k] & RIVER_BIT);
  const visit = (j) => {
    if (stamp[j] === id || T[j] === T_WATER || (T[j] & RIVER_BIT) !== 0) return;
    stamp[j] = id;
    if (mass >= 0 && L[j] !== mass) return;
    const x2 = j % W;
    if (useCone) {
      const vx = rund ? this.dX(x2 + 0.5 - ax) : x2 + 0.5 - ax, vy = (j / W | 0) + 0.5 - ay;
      if (vx * vx + vy * vy > r0q) {
        const along = vx * adx + vy * ady;
        if (along <= 0 || !(Math.abs(vx * ady - vy * adx) <= r0 + along * 1.2)) return;
      }
    }
    let n = 0;
    if (x2 > 0 ? O[j - 1] === me : rund && O[j + W - 1] === me) n++;
    if (x2 < W - 1 ? O[j + 1] === me : rund && O[j - W + 1] === me) n++;
    if (j >= W && O[j - W] === me) n++;
    if (j < N - W && O[j + W] === me) n++;
    cand.push(j);
    weight.push(n);
  };
  const collect = (c) => {
    const l = O[c - 1] === target, r = O[c + 1] === target;
    if (l && c % W > 0) visit(c - 1);
    if (r && c % W < W - 1) visit(c + 1);
    if (rund) {
      const x2 = c % W;
      if (x2 === 0 && O[c + W - 1] === target) visit(c + W - 1);
      else if (x2 === W - 1 && O[c - W + 1] === target) visit(c - W + 1);
    }
    if (c >= W && O[c - W] === target) visit(c - W);
    if (c < N - W && O[c + W] === target) visit(c + W);
  };
  if (a.bridge.size && this.tick % 10 === a.id % 10) {
    for (const c of a.bridge) {
      let live = false;
      for (const k of this.neighbors4(c)) if (k >= 0 && (isLandFor(k) || this.terrain[k] & RIVER_BIT && this.owner[k] === 0)) {
        live = true;
        break;
      }
      if (!live) a.bridge.delete(c);
    }
  }
  const collectFront = () => {
    for (const c of p.border) collect(c);
    for (const c of a.bridge) collect(c);
    if (a.beachhead >= 0 && this.owner[a.beachhead] === a.attacker) collect(a.beachhead);
  };
  let filling = false;
  if (this.options.fillGaps) {
    if (this.tick - a.gapsAt >= 15 + a.id % 5) {
      a.gaps = this.findGaps(a.attacker, a.target, a.crossRivers, mass);
      a.gapsAt = this.tick;
    }
    if (a.gaps.length) {
      const left = [];
      for (const j of a.gaps) {
        if (this.owner[j] !== a.target) continue;
        left.push(j);
        if (this.stamp[j] === id) continue;
        let n = 0;
        for (const k of this.neighbors4(j)) if (k >= 0 && this.owner[k] === a.attacker) n++;
        if (!n) continue;
        this.stamp[j] = id;
        cand.push(j);
        weight.push(n);
      }
      a.gaps = left;
      filling = cand.length > 0;
    }
  }
  void filling;
  collectFront();
  if (!cand.length && useCone) {
    useCone = false;
    id = ++this.stampId;
    collectFront();
  }
  if (!cand.length) {
    finish();
    return;
  }
  if (a.fx < 0 || this.tick % 5 === 0) this.updateFront(a, cand);
  for (let k = 0; k < cand.length; k++) {
    if (a.troops < 1) break;
    const c = cand[k];
    const chance2 = Math.min(1, this.terrainSpeed(c) * (0.1 + 0.11 * weight[k]) * (a.target ? 0.6 : 1) * (useCone ? 1.5 : 1) * this.scale);
    if (this.rng() > chance2) continue;
    const cost = this.cellCost(c, a.attacker, a.target);
    if (a.troops < cost) {
      finish();
      break;
    }
    a.troops -= cost;
    if (this.terrain[c] & RIVER_BIT) {
      if (a.bridge.size < 4e3) a.bridge.add(c);
    } else {
      this.capture(c, a.attacker, a.target);
    }
  }
}
function findGaps(pid, target, crossRivers, mass = -1) {
  const p = this.players[pid];
  const T = this.terrain, O = this.owner, W = this.W, N = this.N, vor = this.rund ? W - 1 : -1;
  const links = (c, x2) => x2 > 0 ? c - 1 : vor < 0 ? -1 : c + vor, rechts = (c, x2) => x2 < W - 1 ? c + 1 : vor < 0 ? -1 : c - vor;
  const cap = 250 * this.cellArea;
  const q = this.gapQueue ?? (this.gapQueue = new Int32Array(cap + 8));
  const passStart = this.stampId + 1;
  const out = [];
  let budget = 12e3;
  const river = (j) => !crossRivers && (T[j] & RIVER_BIT) !== 0;
  for (const c of p.border) {
    if (budget <= 0) break;
    if (mass >= 0 && this.landmass[c] !== mass) continue;
    const cx = c % W;
    for (let d = 0; d < 4; d++) {
      const s = d === 0 ? links(c, cx) : d === 1 ? rechts(c, cx) : d === 2 ? c >= W ? c - W : -1 : c < N - W ? c + W : -1;
      if (s < 0 || O[s] !== target || T[s] === T_WATER || river(s)) continue;
      const sx = s % W;
      let own = 0, closed = 0;
      for (let e = 0; e < 4; e++) {
        const k = e === 0 ? links(s, sx) : e === 1 ? rechts(s, sx) : e === 2 ? s >= W ? s - W : -1 : s < N - W ? s + W : -1;
        if (k < 0 || T[k] === T_WATER || T[k] & RIVER_BIT) closed++;
        else if (O[k] === pid) own++;
      }
      const notch = own >= 2 && own + closed >= 3;
      if (this.stamp[s] >= passStart) {
        if (notch) out.push(s);
        continue;
      }
      const sid = ++this.stampId;
      let t = 0, open = false;
      q[t++] = s;
      this.stamp[s] = sid;
      for (let h = 0; h < t && !open; h++) {
        const a = q[h], ax = a % W;
        if (--budget <= 0) {
          open = true;
          break;
        }
        for (let e = 0; e < 4; e++) {
          const j = e === 0 ? links(a, ax) : e === 1 ? rechts(a, ax) : e === 2 ? a >= W ? a - W : -1 : a < N - W ? a + W : -1;
          if (j < 0 || this.stamp[j] === sid || T[j] === T_WATER || T[j] & RIVER_BIT || O[j] === pid) continue;
          if (O[j] !== target) {
            open = true;
            break;
          }
          if (river(j)) continue;
          if (this.stamp[j] >= passStart || t >= cap) {
            open = true;
            break;
          }
          this.stamp[j] = sid;
          q[t++] = j;
        }
      }
      if (!open) for (let k = 0; k < t; k++) out.push(q[k]);
      else if (notch) out.push(s);
    }
  }
  return out;
}
function updateFront(a, cand) {
  let sx = 0, sy = 0;
  const x0 = cand[0] % this.W;
  for (const c of cand) {
    sx += this.rund ? x0 + this.dX(c % this.W - x0) : c % this.W;
    sy += c / this.W | 0;
  }
  sx /= cand.length;
  sy /= cand.length;
  let best = cand[0], bd = Infinity;
  for (const c of cand) {
    const dx = this.dX(c % this.W - sx), dy = (c / this.W | 0) - sy, d = dx * dx + dy * dy;
    if (d < bd) {
      bd = d;
      best = c;
    }
  }
  const x2 = best % this.W, y = best / this.W | 0;
  if (a.fx < 0 || Math.abs(this.dX(a.fx - x2)) + Math.abs(a.fy - y) > 60 * this.scale) {
    a.fx = x2;
    a.fy = y;
  } else {
    a.fx = this.wickel(a.fx + this.dX(x2 - a.fx) * 0.35);
    a.fy += (y - a.fy) * 0.35;
  }
}
function retreat(pid, target) {
  let back = 0;
  for (const a of this.attacks) {
    if (a.attacker === pid && a.target === target) {
      back += a.troops;
      a.troops = 0;
    }
  }
  this.players[pid].troops += back;
  this.attacks = this.attacks.filter((a) => a.troops >= 1);
  return Math.floor(back);
}

// src/game/sim/boats.ts
var boats_exports = {};
__export(boats_exports, {
  boatsOf: () => boatsOf,
  castOff: () => castOff,
  countSeaCoast: () => countSeaCoast,
  findLanding: () => findLanding,
  launchBoat: () => launchBoat,
  maxBoats: () => maxBoats,
  orderBoat: () => orderBoat,
  planCourse: () => planCourse,
  processPlans: () => processPlans,
  sharedWater: () => sharedWater
});
function boatsOf(pid) {
  let n = 0;
  for (const b of this.boats) if (b.owner === pid) n++;
  for (const pl of this.plans) if (pl.pid === pid) n++;
  return n;
}
function maxBoats(p) {
  return this.rules.boats + p.counts.port;
}
function orderBoat(pid, cell, ratio) {
  const p = this.players[pid];
  if (!p.alive || !this.running || !this.isLand(cell)) return "none";
  const target = this.owner[cell];
  if (target === pid) return "none";
  if (target && this.isAllied(pid, target)) return "ally";
  const troops = Math.floor(p.troops * (ratio ?? p.attackRatio));
  if (troops < 1) return "none";
  return this.launchBoat(pid, cell, troops) ? "boat" : "none";
}
function countSeaCoast(p, i2, d) {
  const seen = [];
  for (const j of this.neighbors4(i2)) {
    if (j < 0) continue;
    const b = this.waterBody[j];
    if (b < 0 || seen.includes(b)) continue;
    seen.push(b);
    p.seaCoast.set(b, (p.seaCoast.get(b) ?? 0) + d);
  }
}
function sharedWater(p, c) {
  if (!this.shore[c]) return -1;
  for (const j of this.neighbors4(c)) {
    if (j < 0) continue;
    const b = this.waterBody[j];
    if (b >= 0 && (p.seaCoast.get(b) ?? 0) > 0) return b;
  }
  return -1;
}
function findLanding(pid, cell) {
  const p = this.players[pid];
  const target = this.owner[cell];
  const search = (sameOwner) => {
    const id = ++this.stampId;
    const q = this.landQueue, cap = q.length - 4;
    let head = 0, tail = 0;
    q[tail++] = cell;
    this.stamp[cell] = id;
    while (head < tail) {
      const c = q[head++];
      if (this.sharedWater(p, c) >= 0 && this.owner[c] !== pid) return c;
      for (const j of this.neighbors4(c)) {
        if (j < 0 || this.stamp[j] === id || !this.isLand(j)) continue;
        if (sameOwner && this.owner[j] !== target) continue;
        if (tail >= cap) return -1;
        this.stamp[j] = id;
        q[tail++] = j;
      }
    }
    return -1;
  };
  const own = search(true);
  return own >= 0 ? own : search(false);
}
function launchBoat(pid, cell, troops, unlimited = false) {
  const p = this.players[pid];
  if (!unlimited && this.boatsOf(pid) >= this.maxBoats(p)) return false;
  const landing = this.findLanding(pid, cell);
  if (landing < 0) return false;
  if (this.owner[landing] && this.isAllied(pid, this.owner[landing])) return false;
  const body = this.sharedWater(p, landing);
  p.troops -= troops;
  this.plans.push({ pid, landing, body, troops, started: false, head: 0, tail: 0, id: 0 });
  return true;
}
function processPlans(budget) {
  const W = this.W, N = this.N, owner = this.owner, terrain = this.terrain, stamp = this.boatStamp, shore = this.shore;
  const rund = this.rund, prev = this.boatPrev, q = this.boatQueue;
  while (this.plans.length && budget > 0) {
    const pl = this.plans[0];
    const p = this.players[pl.pid];
    if (!p.alive) {
      this.plans.shift();
      continue;
    }
    if (pl.base) {
      budget = this.planCourse(pl, budget);
      if (budget < 0) return;
      this.plans.shift();
      continue;
    }
    if (!pl.started) {
      pl.started = true;
      pl.id = ++this.boatStampId;
      pl.head = pl.tail = 0;
      for (const j of this.neighbors4(pl.landing)) if (j >= 0 && this.waterBody[j] === pl.body) {
        stamp[j] = pl.id;
        prev[j] = -1;
        q[pl.tail++] = j;
      }
    }
    const id = pl.id, pid = pl.pid;
    let found = -1;
    while (pl.head < pl.tail && budget-- > 0) {
      const c = q[pl.head++];
      const x2 = c % W;
      const n0 = x2 > 0 ? c - 1 : rund ? c + W - 1 : -1, n1 = x2 < W - 1 ? c + 1 : rund ? c - W + 1 : -1, n2 = c >= W ? c - W : -1, n3 = c < N - W ? c + W : -1;
      if (n0 >= 0 && owner[n0] === pid && shore[n0] || n1 >= 0 && owner[n1] === pid && shore[n1] || n2 >= 0 && owner[n2] === pid && shore[n2] || n3 >= 0 && owner[n3] === pid && shore[n3]) {
        found = c;
        break;
      }
      for (const j of [n0, n1, n2, n3]) {
        if (j >= 0 && stamp[j] !== id && (terrain[j] === T_WATER || (terrain[j] & RIVER_BIT) !== 0)) {
          stamp[j] = id;
          prev[j] = c;
          q[pl.tail++] = j;
        }
      }
    }
    if (found < 0 && pl.head < pl.tail) return;
    if (found >= 0) {
      const base = [];
      for (let c = found; c >= 0; c = prev[c]) base.push(c);
      pl.base = Int32Array.from(base);
      continue;
    }
    this.plans.shift();
    p.troops += pl.troops;
  }
}
function lane(c, landing) {
  const p = Array.from(c);
  p.push(landing);
  return p;
}
function planCourse(pl, budget) {
  const base = pl.base, s = this.boatGrid(), p = this.players[pl.pid];
  let course = base;
  if (base.length > 6 && this.plans.length <= 12) {
    const j = pl.course ??= this.startCourse(s, base[0], base[base.length - 1], this.options.seed + this.nextBoatId), before = j.spent;
    course = this.searchCourse(s, j, Math.ceil(budget / 3));
    if (course === void 0 && j.spent < 3e5 * this.cellArea) return -1;
    budget -= (j.spent - before) * 3;
  }
  this.castOff(p, pl.landing, pl.troops, lane(this.sail(s, course ?? base, this.nextBoatId, "boat"), pl.landing));
  return Math.max(0, budget);
}
function castOff(p, landing, troops, path6) {
  this.boats.push({ id: this.nextBoatId++, owner: p.id, troops, path: Int32Array.from(path6), pos: 0, landing, speed: (p.counts.port ? 4 : 2.5) * this.scale });
  this.events.push({ kind: "boat", owner: p.id, landing });
  if (p.isBot) this.botBoats++;
}

// src/game/sim/building.ts
var building_exports = {};
__export(building_exports, {
  armCity: () => armCity,
  build: () => build2,
  buildCost: () => buildCost,
  buildingRange: () => buildingRange,
  canBuild: () => canBuild,
  fortAlarm: () => fortAlarm,
  instantTroops: () => instantTroops,
  levy: () => levy,
  recountBuildings: () => recountBuildings,
  sellBuilding: () => sellBuilding,
  sellRefund: () => sellRefund,
  setTax: () => setTax,
  siteProblem: () => siteProblem,
  typeLevel: () => typeLevel,
  upgradeBuilding: () => upgradeBuilding,
  upgradeCost: () => upgradeCost,
  upgradeCostType: () => upgradeCostType
});
var STEEP = 5;
function buildCost(p, type) {
  const d = BUILDING[type];
  let n = 0, k = 1;
  for (const b of this.buildings.values()) if (b.owner === p.id && b.type === type && b.paid !== 0) n++;
  for (let i2 = 0; i2 < n && i2 < STEEP; i2++) k *= d.costFactor;
  if (n > STEEP) k *= 1 + 0.25 * (n - STEEP);
  return Math.round(d.baseCost * k * this.priceFactor);
}
function canBuild(pid, cell, type) {
  if (!this.running) return "Noch nicht";
  const platz = this.siteProblem(pid, cell, type);
  if (platz) return platz;
  const p = this.players[pid];
  if (p.gold < this.buildCost(p, type)) return "Zu wenig Gold";
  return null;
}
function siteProblem(pid, cell, type) {
  if (!this.buildable(type)) return this.arena && ARENA_BANNED.includes(type) ? "In der Arena nicht verf\xFCgbar" : "In dieser Partie nicht verf\xFCgbar";
  if (cell < 0 || this.owner[cell] !== pid) return "Nur auf eigenem Land";
  if (this.buildings.has(cell)) return "Feld belegt";
  if (BUILDING[type].coastal && !this.coastal[cell]) return "Muss an der K\xFCste stehen";
  if (type === "port" && this.portWater(cell) < 0) return "Kein Zugang zum offenen Meer";
  const x2 = cell % this.W, y = cell / this.W | 0;
  for (const b of this.buildings.values()) {
    const dx = this.dX(b.cell % this.W - x2), dy = (b.cell / this.W | 0) - y;
    if (dx * dx + dy * dy < 144 * this.cellArea) return "Zu nah an einem Geb\xE4ude";
  }
  return null;
}
function build2(pid, cell, type) {
  const p = this.players[pid];
  if (this.canBuild(pid, cell, type)) return false;
  const paid = this.buildCost(p, type);
  p.gold -= paid;
  this.buildings.set(cell, { type, cell, owner: pid, paid, ready: this.tick, tradeAt: this.tick + 50 });
  p.counts[type]++;
  this.recountBuildings();
  this.recentBuilds.push({ cell, owner: pid, tick: this.tick });
  if (this.recentBuilds.length > 64) this.recentBuilds.shift();
  this.events.push({ kind: "built", owner: pid, type });
  return true;
}
function recountBuildings() {
  for (const p of this.players) p.lv = { city: 0, barracks: 0, taxHigh: 0, taxLow: 0 };
  for (const b of this.buildings.values()) {
    const lv = this.players[b.owner].lv;
    if (b.type === "city") lv.city += 1 + 0.5 * (this.typeLevel(b.owner, "city") - 1);
    if (b.type === "barracks") lv.barracks += 1 + 0.5 * (this.typeLevel(b.owner, "barracks") - 1);
    if (b.type === "market") {
      if ((b.tax ?? 0) > 0) lv.taxHigh++;
      else if ((b.tax ?? 0) < 0) lv.taxLow++;
    }
  }
}
function buildingRange(b) {
  if (b.type === "fort") return (30 + 5 * (this.typeLevel(b.owner, "fort") - 1)) * this.scale;
  if (b.type === "sam") return SAM.range * this.scale;
  return BUILDING[b.type].radius * this.scale;
}
function typeLevel(pid, type) {
  return this.players[pid]?.upg?.[type] ?? 1;
}
function upgradeCostType(pid, type) {
  return Math.round(BUILDING[type].baseCost * UPGRADE_MULT[Math.min(MAX_LEVEL, this.typeLevel(pid, type) + 1)] * this.priceFactor);
}
function upgradeCost(b) {
  return this.upgradeCostType(b.owner, b.type);
}
function upgradeBuilding(pid, cell) {
  const b = this.buildings.get(cell), p = this.players[pid];
  if (!this.running || !b || b.owner !== pid) return "Nicht m\xF6glich";
  if (!UPGRADABLE.includes(b.type)) return "Nicht ausbaubar";
  const L = this.typeLevel(pid, b.type);
  if (L >= this.rules.maxLevel) return "H\xF6chste Stufe";
  const cost = this.upgradeCost(b);
  if (p.gold < cost) return "Zu wenig Gold";
  p.gold -= cost;
  (p.upg ??= {})[b.type] = L + 1;
  this.recountBuildings();
  return null;
}
function setTax(pid, cell, dir) {
  const b = this.buildings.get(cell);
  if (!b || b.owner !== pid || b.type !== "market") return "Nicht m\xF6glich";
  const t = Math.max(-1, Math.min(1, (b.tax ?? 0) + dir));
  if (t === (b.tax ?? 0)) return dir > 0 ? "Schon hoch" : "Schon niedrig";
  b.tax = t;
  this.recountBuildings();
  return null;
}
function armCity(pid, cell) {
  return this.instantTroops(pid, cell, "city", 0.1, 1.5, 45);
}
function levy(pid, cell) {
  return this.instantTroops(pid, cell, "barracks", 0.15, 1, 60);
}
function instantTroops(pid, cell, type, share, price, cdSec) {
  const b = this.buildings.get(cell), p = this.players[pid];
  if (!this.running || !b || b.owner !== pid || b.type !== type) return "Nicht m\xF6glich";
  if ((b.cd ?? 0) > this.tick) return `noch ${Math.ceil(((b.cd ?? 0) - this.tick) / TICKS_PER_SECOND)} s`;
  const max2 = this.maxTroops(p), n = Math.floor(Math.min(max2 * share, max2 - p.troops));
  if (n < 1) return "Heer ist voll";
  const cost = Math.round(n * price * this.priceFactor);
  if (p.gold < cost) return "Zu wenig Gold";
  p.gold -= cost;
  p.troops += n;
  b.cd = this.tick + cdSec * TICKS_PER_SECOND;
  return n;
}
function fortAlarm(pid, cell) {
  const b = this.buildings.get(cell);
  if (!this.running || !b || b.owner !== pid || b.type !== "fort") return "Nicht m\xF6glich";
  if ((b.cd ?? 0) > this.tick) return `noch ${Math.ceil(((b.cd ?? 0) - this.tick) / TICKS_PER_SECOND)} s`;
  b.alarmUntil = this.tick + 30 * TICKS_PER_SECOND;
  b.cd = this.tick + 120 * TICKS_PER_SECOND;
  return null;
}
function sellRefund(b) {
  return Math.round(0.5 * (b.paid || BUILDING[b.type].baseCost * this.priceFactor));
}
function sellBuilding(pid, cell) {
  const b = this.buildings.get(cell);
  if (!this.running || !b || b.owner !== pid) return 0;
  const p = this.players[pid];
  const refund = this.sellRefund(b);
  p.counts[b.type]--;
  this.buildings.delete(cell);
  p.gold += refund;
  this.recountBuildings();
  return refund;
}

// src/game/sim/diplomacy.ts
var diplomacy_exports = {};
__export(diplomacy_exports, {
  acceptAlliance: () => acceptAlliance,
  atWar: () => atWar,
  breakAlliance: () => breakAlliance,
  callForHelp: () => callForHelp,
  declineAlliance: () => declineAlliance,
  donate: () => donate,
  donateGold: () => donateGold,
  hasOffer: () => hasOffer,
  isAllied: () => isAllied,
  isTraitor: () => isTraitor,
  offerAlliance: () => offerAlliance,
  relation: () => relation
});
function remember(p, who, change) {
  if (p.mind) p.mind.view.set(who, Math.max(-100, Math.min(100, (p.mind.view.get(who) ?? 0) + change)));
}
function isAllied(a, b) {
  return a !== b && this.players[a].allies.has(b);
}
function hasOffer(from, to) {
  return this.offers.some((o) => o.from === from && o.to === to);
}
function offerAlliance(from, to) {
  if (this.teams || !this.rules.alliances || !this.running || from === to || !to || !this.players[to].alive || this.isAllied(from, to)) return "none";
  if (this.hasOffer(to, from)) {
    this.acceptAlliance(to, from);
    return "allied";
  }
  if (this.hasOffer(from, to)) return "none";
  this.offers.push({ from, to, expires: this.tick + 30 * TICKS_PER_SECOND });
  this.events.push({ kind: "offer", from, to });
  return "offered";
}
function acceptAlliance(from, to) {
  if (!this.hasOffer(from, to)) return false;
  this.offers = this.offers.filter((o) => !(o.from === from && o.to === to) && !(o.from === to && o.to === from));
  const until = this.rules.allianceTime ? this.tick + this.rules.allianceTime * TICKS_PER_SECOND : Number.MAX_SAFE_INTEGER;
  this.players[from].allies.set(to, until);
  this.players[to].allies.set(from, until);
  this.retreat(from, to);
  this.retreat(to, from);
  this.boats = this.boats.filter((b) => {
    const t = this.owner[b.landing];
    if (b.owner === from && t === to || b.owner === to && t === from) {
      this.players[b.owner].troops += b.troops;
      return false;
    }
    return true;
  });
  this.events.push({ kind: "allied", a: from, b: to });
  return true;
}
function declineAlliance(from, to) {
  if (!this.hasOffer(from, to)) return;
  this.offers = this.offers.filter((o) => !(o.from === from && o.to === to));
  this.events.push({ kind: "declined", from, to });
}
function breakAlliance(by, other) {
  if (!this.isAllied(by, other) || this.sameTeam(by, other)) return false;
  this.players[by].allies.delete(other);
  this.players[other].allies.delete(by);
  if (this.rules.traitor) this.players[by].traitorUntil = this.tick + this.rules.traitor * TICKS_PER_SECOND;
  remember(this.players[other], by, -70);
  this.events.push({ kind: "broken", by, other });
  return true;
}
function atWar(a, b) {
  const t = this.players[a].lastFight.get(b);
  return t !== void 0 && this.tick - t < 30 * TICKS_PER_SECOND && !this.isAllied(a, b);
}
function isTraitor(pid) {
  return this.players[pid].traitorUntil > this.tick;
}
function relation(a, b) {
  if (!a || !b || a === b) return "calm";
  if (this.isAllied(a, b)) return "ally";
  if (this.atWar(a, b)) return "war";
  for (const at of this.attacks) {
    if (at.attacker === a && at.target === b || at.attacker === b && at.target === a) return "war";
  }
  return "calm";
}
function donate(from, to, ratio) {
  if (!this.rules.donations || !this.isAllied(from, to)) return 0;
  const p = this.players[from];
  const n = Math.floor(p.troops * ratio);
  if (n < 1) return 0;
  remember(this.players[to], from, Math.min(40, 60 * n / (this.players[to].troops + 1e3)));
  p.troops -= n;
  this.players[to].troops += n;
  this.events.push({ kind: "donated", from, to, troops: n, gold: 0 });
  return n;
}
function callForHelp(from, to) {
  if (!this.isAllied(from, to)) return false;
  const p = this.players[from];
  if (this.tick < p.nextHelp) return false;
  p.nextHelp = this.tick + 20 * TICKS_PER_SECOND;
  const m = this.players[to].mind;
  if (m) {
    m.helpFor = from;
    m.helpUntil = this.tick + 40 * TICKS_PER_SECOND;
  }
  this.events.push({ kind: "helpCalled", from, to });
  return true;
}
function donateGold(from, to, ratio) {
  if (!this.rules.donations || !this.isAllied(from, to)) return 0;
  const p = this.players[from];
  const n = Math.floor(p.gold * ratio);
  if (n < 1) return 0;
  remember(this.players[to], from, Math.min(40, 60 * n / (this.players[to].gold + 5e3)));
  p.gold -= n;
  this.players[to].gold += n;
  this.events.push({ kind: "donated", from, to, troops: 0, gold: n });
  return n;
}

// src/game/sim/missiles.ts
var missiles_exports = {};
__export(missiles_exports, {
  blastRadius: () => blastRadius,
  canLaunch: () => canLaunch,
  impact: () => impact,
  launchMissile: () => launchMissile,
  mysteryStrike: () => mysteryStrike,
  readySilo: () => readySilo,
  samCooldown: () => samCooldown,
  tryIntercept: () => tryIntercept,
  weaponAllowed: () => weaponAllowed
});
function readySilo(pid, cell) {
  const x2 = cell % this.W, y = cell / this.W | 0;
  let best = null, bd = Infinity;
  for (const b of this.buildings.values()) {
    if (b.type !== "silo" || b.owner !== pid || b.ready > this.tick) continue;
    const dx = this.dX(b.cell % this.W - x2), dy = (b.cell / this.W | 0) - y, d = dx * dx + dy * dy;
    if (d < bd) {
      bd = d;
      best = b;
    }
  }
  return best;
}
function weaponAllowed(type) {
  return (type === "nuke" ? this.rules.nukes : this.rules.bombs) && this.buildable("silo");
}
function canLaunch(pid, cell, type) {
  const p = this.players[pid];
  if (!this.running) return "Noch nicht";
  if (!this.weaponAllowed(type)) return "Abgeschaltet";
  if (!p.counts.silo) return "Silo n\xF6tig";
  if (!this.readySilo(pid, cell)) return "Silo l\xE4dt nach";
  if (p.gold < this.weaponCost(type)) return "Zu wenig Gold";
  if (cell < 0 || !this.isLand(cell)) return "Ziel auf Land w\xE4hlen";
  const t = this.owner[cell];
  if (t && this.isAllied(pid, t)) return "Verb\xFCndeter";
  return null;
}
function launchMissile(pid, cell, type) {
  if (this.canLaunch(pid, cell, type)) return false;
  const silo = this.readySilo(pid, cell);
  const w = WEAPONS[type];
  this.players[pid].gold -= this.weaponCost(type);
  silo.ready = this.tick + (type === "nuke" ? 40 : 15) * TICKS_PER_SECOND;
  const sx = silo.cell % this.W, sy = silo.cell / this.W | 0, tx = sx + this.dX(cell % this.W - sx), ty = cell / this.W | 0;
  const dist = Math.max(20 * this.scale, hypot(tx - sx, ty - sy));
  const target = this.owner[cell];
  this.missiles.push({ id: this.nextMissileId++, owner: pid, type, sx, sy, tx, ty, t: 0, step: w.speed * this.scale / dist, target, radius: this.blastRadius(pid, type) });
  this.events.push({ kind: "launch", owner: pid, target, type });
  return true;
}
function mysteryStrike(cell) {
  if (cell < 0 || !this.isLand(cell)) return false;
  const type = "nuke";
  const w = WEAPONS[type];
  const tx = cell % this.W, ty = cell / this.W | 0;
  const dist = 20 * this.scale;
  const target = this.owner[cell];
  this.missiles.push({ id: this.nextMissileId++, owner: 0, type, sx: tx, sy: ty, tx, ty, t: 0, step: w.speed * this.scale / dist, target, radius: this.blastRadius(0, type) });
  this.events.push({ kind: "launch", owner: 0, target, type });
  return true;
}
function tryIntercept(m) {
  const victim = this.owner[this.feld(m.tx, m.ty)];
  const R = SAM.range * this.scale;
  const mx = m.sx + (m.tx - m.sx) * m.t, my = m.sy + (m.ty - m.sy) * m.t;
  for (const b of this.buildings.values()) {
    if (b.type !== "sam" || b.ready > this.tick || b.owner === m.owner || this.isAllied(b.owner, m.owner)) continue;
    if (victim && b.owner !== victim && !this.isAllied(b.owner, victim)) continue;
    const bx = b.cell % this.W, by = Math.floor(b.cell / this.W);
    if (quad(this.dX(bx - mx)) + quad(by - my) > R * R) continue;
    b.ready = this.tick + this.samCooldown(b) * TICKS_PER_SECOND;
    const x2 = Math.round(m.sx + (m.tx - m.sx) * m.t), y = Math.round(m.sy + (m.ty - m.sy) * m.t);
    this.events.push({ kind: "intercepted", owner: b.owner, by: m.owner, cell: this.feld(x2, y), sam: b.cell, type: m.type });
    return true;
  }
  return false;
}
function impact(m) {
  const w = WEAPONS[m.type];
  const r = m.radius ?? w.radius * this.scale;
  const lost = /* @__PURE__ */ new Map();
  if ((this.options.relief || this.options.mp) && !this.arena) this.craters.push({ cell: this.feld(m.tx, m.ty), r, nuke: m.type === "nuke", tick: this.tick });
  const onOwn = m.target === m.owner;
  for (let dy = -r; dy <= r; dy++) for (let dx = -r; dx <= r; dx++) {
    const d2 = dx * dx + dy * dy;
    if (d2 > r * r) continue;
    const i2 = this.feld(m.tx + dx, m.ty + dy);
    if (i2 < 0) continue;
    if (this.terrain[i2] !== T_WATER) this.scorched[i2] = 1;
    const o = this.owner[i2];
    if (!o || o === m.owner && !onOwn || this.isAllied(m.owner, o)) continue;
    if (m.type === "bomb" && d2 > r * r * 0.5 && this.rng() < 0.5) continue;
    const b = this.buildings.get(i2);
    if (b) {
      this.players[b.owner].counts[b.type]--;
      this.buildings.delete(i2);
    }
    const d = this.players[o];
    const density = d.territory ? d.troops / d.territory : 0;
    d.troops = Math.max(0, d.troops - density * (m.type === "nuke" ? 2.6 : 1.5));
    this.setOwner(i2, 0);
    lost.set(o, (lost.get(o) ?? 0) + 1);
  }
  for (const sh of this.ships) {
    if (sh.kind !== "war" || sh.hp <= 0 || sh.owner === m.owner || this.isAllied(m.owner, sh.owner)) continue;
    const f = this.fineOf(sh.at), sx = this.dX(f % this.W - m.tx), sy = Math.floor(f / this.W) - m.ty;
    if (sx * sx + sy * sy <= (r + this.scale) * (r + this.scale)) {
      sh.hp = 0;
      this.events.push({ kind: "sunk", by: m.owner, owner: sh.owner, ship: "war", cell: f });
    }
  }
  const victims = [...lost.keys()];
  if (m.type === "nuke") {
    const nuker = this.players[m.owner];
    nuker.infamyUntil = this.tick + 240 * TICKS_PER_SECOND;
    for (const v of victims) if (v !== m.owner) for (const a of [...this.players[v].allies.keys()]) {
      if (this.isAllied(a, m.owner)) {
        this.players[a].allies.delete(m.owner);
        nuker.allies.delete(a);
        this.events.push({ kind: "broken", by: a, other: m.owner });
      }
    }
  }
  for (const v of victims) this.players[v].bombedAt = this.tick;
  this.events.push({ kind: "impact", owner: m.owner, cell: this.feld(m.tx, m.ty), type: m.type, victims, radius: r });
}
function samCooldown(b) {
  return SAM.cooldown - 3.5 * (this.typeLevel(b.owner, "sam") - 1);
}
function blastRadius(pid, type) {
  return Math.round(WEAPONS[type].radius * (1 + 0.15 * (this.typeLevel(pid, "silo") - 1)) * this.scale);
}

// src/game/sim/sea.ts
var sea_exports = {};
__export(sea_exports, {
  coarseDist: () => coarseDist,
  coarseOf: () => coarseOf,
  fineOf: () => fineOf,
  portWater: () => portWater,
  route: () => route,
  sea: () => sea,
  seaRegion: () => seaRegion,
  shipCell: () => shipCell,
  stepTrade: () => stepTrade
});
function fineOf(c) {
  const s = this.scale, h = s >> 1, CW = this.CW;
  return ((c / CW | 0) * s + h) * this.W + c % CW * s + h;
}
function coarseOf(i2) {
  const s = this.scale;
  return ((i2 / this.W | 0) / s | 0) * this.CW + (i2 % this.W / s | 0);
}
function shipCell(s) {
  return this.fineOf(s.at);
}
function sea() {
  if (!this.seaMask) {
    const CW = this.CW, CH = this.CH, CN = CW * CH, m = new Uint8Array(CN);
    for (let c = 0; c < CN; c++) {
      const f = this.fineOf(c);
      m[c] = this.terrain[f] === T_WATER && !this.isVoid(f) ? 1 : 0;
    }
    this.seaMask = m;
    const comp = new Int32Array(CN).fill(-1), q = new Int32Array(CN), size = [];
    for (let s0 = 0; s0 < CN; s0++) {
      if (!m[s0] || comp[s0] >= 0) continue;
      const id = size.length;
      let h = 0, t = 0;
      q[t++] = s0;
      comp[s0] = id;
      while (h < t) {
        const c = q[h++], x2 = c % CW;
        const l = x2 > 0 ? c - 1 : this.rund ? c + CW - 1 : -1, r = x2 < CW - 1 ? c + 1 : this.rund ? c - CW + 1 : -1;
        if (l >= 0 && m[l] && comp[l] < 0) {
          comp[l] = id;
          q[t++] = l;
        }
        if (r >= 0 && m[r] && comp[r] < 0) {
          comp[r] = id;
          q[t++] = r;
        }
        if (c >= CW && m[c - CW] && comp[c - CW] < 0) {
          comp[c - CW] = id;
          q[t++] = c - CW;
        }
        if (c < CN - CW && m[c + CW] && comp[c + CW] < 0) {
          comp[c + CW] = id;
          q[t++] = c + CW;
        }
      }
      size.push(t);
    }
    void CH;
    this.seaComp = comp;
    this.seaCompSize = size;
  }
  return this.seaMask;
}
function portWater(cell) {
  const cached = this.portSea.get(cell);
  if (cached !== void 0) return cached;
  const sea2 = this.sea(), CW = this.CW, CH = this.CH, pc = this.coarseOf(cell);
  const px = pc % CW, py = pc / CW | 0;
  let best = -1, bd = Infinity, bs = -1;
  for (let dy = -5; dy <= 5; dy++) for (let dx = -5; dx <= 5; dx++) {
    let x2 = px + dx;
    const y = py + dy;
    if (this.rund) x2 = (x2 + CW) % CW;
    if (x2 < 0 || y < 0 || x2 >= CW || y >= CH) continue;
    const c = y * CW + x2, d = dx * dx + dy * dy;
    if (!sea2[c]) continue;
    const sz = this.seaCompSize[this.seaComp[c]];
    if (sz > bs || sz === bs && d < bd) {
      bs = sz;
      bd = d;
      best = c;
    }
  }
  if (bs < 30) best = -1;
  this.portSea.set(cell, best);
  return best;
}
function seaRegion(c) {
  this.sea();
  return this.seaComp[c];
}
function coarseDist(a, b) {
  const CW = this.CW;
  return hypot(this.dXgrob(a % CW - b % CW), (a / CW | 0) - (b / CW | 0));
}
function route(from, to, variant = -1) {
  const key = from + ">" + to + (variant < 0 ? "" : "#" + variant);
  const r = this.routes.get(key);
  if (r !== void 0) return r;
  if (this.seaRegion(from) !== this.seaRegion(to)) {
    this.routes.set(key, null);
    return null;
  }
  if (!this.routeJobs.some((j) => j.key === key) && this.routeJobs.length < 40) {
    this.routeJobs.push({ key, from, to, variant });
  }
  return void 0;
}
function stepTrade() {
  if (this.tick % 10 || !this.rules.trade) return;
  const ports = [];
  for (const b of this.buildings.values()) if (b.type === "port") ports.push(b);
  if (ports.length < 2) return;
  for (const b of ports) {
    if (b.tradeOff || this.tick < (b.tradeAt ?? 0)) continue;
    const p = this.players[b.owner];
    if (!p.alive) continue;
    const from = this.portWater(b.cell);
    if (from < 0) {
      b.tradeAt = this.tick + 600;
      continue;
    }
    const region = this.seaRegion(from);
    const cand = [];
    for (const o of ports) {
      if (o === b || o.tradeOff || o.owner !== b.owner && !this.isAllied(b.owner, o.owner)) continue;
      const w = this.portWater(o.cell);
      if (w >= 0 && w !== from && this.seaRegion(w) === region) cand.push(o);
    }
    if (!cand.length) {
      b.tradeAt = this.tick + 100;
      continue;
    }
    let mine = 0;
    for (const s of this.ships) if (s.kind === "trade" && s.owner === b.owner) mine++;
    if (mine >= 3 * p.counts.port) {
      b.tradeAt = this.tick + 50;
      continue;
    }
    const d = cand[Math.floor(this.rng() * cand.length)];
    const r = this.tradeCourse(from, this.portWater(d.cell));
    if (r === void 0) {
      b.tradeAt = this.tick + 20;
      continue;
    }
    if (r === null || r.length < 2) {
      b.tradeAt = this.tick + 150;
      continue;
    }
    this.ships.push({
      id: this.nextShipId,
      kind: "trade",
      owner: b.owner,
      home: b.cell,
      at: r[0],
      path: this.sail(this.shipGrid(), r, this.nextShipId, "trade"),
      pos: 0,
      speed: 1.6,
      dest: d.cell,
      value: Math.round(300 + r.length / 1.16 * 6),
      hp: 1,
      state: "patrol",
      reload: 0,
      goal: -1,
      stuck: 0,
      station: -1
    });
    this.nextShipId++;
    b.tradeAt = this.tick + TRADE_INTERVAL + Math.floor(this.rng() * 80);
  }
}

// src/game/sim/course.ts
var course_exports = {};
__export(course_exports, {
  COURSE_VARIANTS: () => COURSE_VARIANTS,
  boatGrid: () => boatGrid,
  processCourses: () => processCourses,
  sail: () => sail,
  searchCourse: () => searchCourse,
  shipGrid: () => shipGrid,
  startCourse: () => startCourse,
  tradeCourse: () => tradeCourse
});
var OFFING = 7;
var COURSE_VARIANTS = 6;
var STEP_SHIP = 1.1;
var STEP_BOAT = 0.8;
var LOST_TRADE = 0.06;
var LOST_BOAT = 0.04;
var hash2 = (a, b, c) => {
  let h = Math.imul(a ^ 2654435769, 2246822507) ^ Math.imul(b + 2135587861, 3266489909) ^ Math.imul(c + 374761393, 668265263);
  h = Math.imul(h ^ h >>> 15, 739982445);
  h = Math.imul(h ^ h >>> 12, 695872825);
  return (h ^ h >>> 15) >>> 0;
};
function makeGrid(w, h, unit, rund, nav) {
  const N = w * h, clear = new Uint8Array(N), at = (c, inside) => inside ? clear[c] : 0;
  const l = (x2) => x2 > 0 || !rund ? 1 : 1 - w, r = (x2) => x2 < w - 1 || !rund ? 1 : 1 - w;
  for (let c = 0; c < N; c++) clear[c] = nav(c) ? 255 : 0;
  for (let runde = rund ? 2 : 1; runde > 0; runde--) {
    for (let y = 0; y < h; y++) for (let x2 = 0; x2 < w; x2++) {
      const c = y * w + x2;
      if (!clear[c]) continue;
      clear[c] = Math.min(clear[c], at(c - l(x2), rund || x2 > 0) + 3, at(c - w, y > 0) + 3, at(c - w - l(x2), (rund || x2 > 0) && y > 0) + 4, at(c - w + r(x2), (rund || x2 < w - 1) && y > 0) + 4);
    }
    for (let y = h - 1; y >= 0; y--) for (let x2 = w - 1; x2 >= 0; x2--) {
      const c = y * w + x2;
      if (!clear[c]) continue;
      clear[c] = Math.min(clear[c], at(c + r(x2), rund || x2 < w - 1) + 3, at(c + w, y < h - 1) + 3, at(c + w + r(x2), (rund || x2 < w - 1) && y < h - 1) + 4, at(c + w - l(x2), (rund || x2 > 0) && y < h - 1) + 4);
    }
  }
  const cost = new Float32Array(256);
  for (let k = 0; k < 256; k++) {
    const near2 = Math.max(0, 1 - k / 3 / (OFFING * unit));
    cost[k] = 1 + 1.6 * near2 * near2;
  }
  return { w, h, rund, unit, clear, cost, stamp: new Int32Array(N), prev: new Int32Array(N), g: new Float32Array(N), id: 0 };
}
function shipGrid() {
  if (!this.gridShip) {
    const m = this.sea();
    this.gridShip = makeGrid(this.CW, this.CH, 1, this.rund, (c) => m[c] === 1);
  }
  return this.gridShip;
}
function boatGrid() {
  return this.gridBoat ??= makeGrid(this.W, this.H, this.scale, this.rund, (c) => this.isNav(c));
}
function startCourse(s, from, to, seed) {
  const pitch = 26 * s.unit, nw = Math.ceil(s.w / pitch) + 2, nh = Math.ceil(s.h / pitch) + 2;
  const noise3 = new Float32Array(nw * nh), rnd = mulberry32(hash2(seed, from, to));
  for (let k = 0; k < noise3.length; k++) noise3[k] = 0.28 * rnd();
  const j = { from, to, id: ++s.id, hf: [], hn: [], noise: noise3, nw, pitch, spent: 0 };
  s.stamp[from] = j.id;
  s.g[from] = 0;
  s.prev[from] = -1;
  heapPush(j.hf, j.hn, 0, from);
  return j;
}
var ring = (s, x2) => s.rund ? (x2 % s.w + s.w) % s.w : x2;
var kurz = (s, d) => !s.rund ? d : d > s.w / 2 ? d - s.w : d < -s.w / 2 ? d + s.w : d;
function costAt(s, j, x2, y) {
  const fx = x2 / j.pitch, fy = y / j.pitch, ix = fx | 0, iy = fy | 0, u = fx - ix, v = fy - iy, k = iy * j.nw + ix, n = j.noise;
  return s.cost[s.clear[y * s.w + x2]] + (n[k] * (1 - u) + n[k + 1] * u) * (1 - v) + (n[k + j.nw] * (1 - u) + n[k + j.nw + 1] * u) * v;
}
function searchCourse(s, j, budget) {
  const { w, h, clear, stamp, prev, g } = s, id = j.id, tx = j.to % w, ty = j.to / w | 0;
  while (j.hn.length) {
    if (budget-- <= 0) return void 0;
    const c = heapPop(j.hf, j.hn);
    if (stamp[c] === -id) continue;
    if (c === j.to) return trace(s, j);
    stamp[c] = -id;
    j.spent++;
    const cx = c % w, cy = c / w | 0;
    for (let dy = -1; dy <= 1; dy++) for (let dx = -1; dx <= 1; dx++) {
      if (!dx && !dy) continue;
      const nx = ring(s, cx + dx), ny = cy + dy;
      if (nx < 0 || ny < 0 || nx >= w || ny >= h) continue;
      const n = ny * w + nx, diag = dx !== 0 && dy !== 0;
      if (!clear[n] || stamp[n] === -id) continue;
      if (diag && (!clear[cy * w + nx] || !clear[ny * w + cx])) continue;
      const ng = g[c] + (diag ? 1.4142 : 1) * costAt(s, j, nx, ny);
      if (stamp[n] === id && g[n] <= ng) continue;
      stamp[n] = id;
      g[n] = ng;
      prev[n] = c;
      const ax = Math.abs(kurz(s, nx - tx)), ay = Math.abs(ny - ty);
      heapPush(j.hf, j.hn, ng + 1.12 * (Math.max(ax, ay) + 0.4142 * Math.min(ax, ay)), n);
    }
  }
  return null;
}
function trace(s, j) {
  const { w, prev, g } = s, path6 = [];
  for (let c = j.to; c >= 0; c = prev[c]) {
    path6.push(c);
    if (c === j.from) break;
  }
  path6.reverse();
  const out = [path6[0]];
  for (let i2 = 0; i2 < path6.length - 1; ) {
    let best = i2 + 1, miss = 0;
    for (let k = i2 + 3; k < path6.length + 2 && miss < 6; k += 3) {
      const e = Math.min(k, path6.length - 1);
      if (lineCost(s, j, path6[i2], path6[e]) <= (g[path6[e]] - g[path6[i2]]) * 1.015 + 0.5) {
        best = e;
        miss = 0;
      } else miss++;
      if (e === path6.length - 1) break;
    }
    const a = path6[i2], b = path6[best], ax = a % w, ay = a / w | 0, dx = kurz(s, b % w - ax), dy = (b / w | 0) - ay;
    const n = Math.max(1, Math.ceil(hypot(dx, dy)));
    for (let k = 1; k <= n; k++) out.push(Math.round(ay + dy * k / n) * w + ring(s, Math.round(ax + dx * k / n)));
    i2 = best;
  }
  return Int32Array.from(out);
}
function lineCost(s, j, a, b) {
  const w = s.w, ax = a % w, ay = a / w | 0, dx = kurz(s, b % w - ax), dy = (b / w | 0) - ay;
  const len = hypot(dx, dy), n = Math.max(1, Math.ceil(len));
  let sum = 0;
  for (let k = 1; k <= n; k++) {
    const x2 = ring(s, Math.round(ax + dx * k / n)), y = Math.round(ay + dy * k / n);
    if (!s.clear[y * w + x2]) return Infinity;
    sum += costAt(s, j, x2, y);
  }
  return sum * len / n;
}
function sail(s, course, seed, kind) {
  const n = course.length;
  if (n < 4) return course;
  const { w, h, clear, unit } = s, rnd = mulberry32(hash2(seed, course[0], course[n - 1]));
  const X = new Float64Array(n), Y = new Float64Array(n);
  for (let k = 0; k < n; k++) {
    X[k] = k ? X[k - 1] + kurz(s, course[k] % w - ring(s, X[k - 1])) : course[k] % w;
    Y[k] = course[k] / w | 0;
  }
  const room = (x2, y) => {
    const ix = ring(s, Math.round(x2)), iy = Math.round(y);
    return ix < 0 || iy < 0 || ix >= w || iy >= h ? 0 : clear[iy * w + ix] / 3;
  };
  const smooth = (rounds) => {
    for (let r = 0; r < rounds; r++) {
      let px = X[0], py = Y[0];
      for (let k = 1; k < n - 1; k++) {
        const ox = X[k], oy = Y[k], nx = (px + 2 * ox + X[k + 1]) / 4, ny = (py + 2 * oy + Y[k + 1]) / 4;
        px = ox;
        py = oy;
        if (room(nx, ny) >= Math.min(2, room(ox, oy))) {
          X[k] = nx;
          Y[k] = ny;
        }
      }
    }
  };
  const shift = (i0, i1, off, strict) => {
    const nx = [], ny = [];
    for (let k = i0; k <= i1; k++) {
      const a = Math.max(0, k - 6), b = Math.min(n - 1, k + 6), dx = X[b] - X[a], dy = Y[b] - Y[a], l = hypot(dx, dy) || 1;
      let o = off((k - i0) / (i1 - i0));
      if (!strict) {
        const m = Math.max(0, room(X[k], Y[k]) - 2) * 0.6;
        o = Math.max(-m, Math.min(m, o));
      }
      const x2 = X[k] - dy / l * o, y = Y[k] + dx / l * o;
      if (strict && Math.abs(o) > 1 && room(x2, y) < 3 * unit) return false;
      nx.push(x2);
      ny.push(y);
    }
    for (let k = i0; k <= i1; k++) {
      X[k] = nx[k - i0];
      Y[k] = ny[k - i0];
    }
    return true;
  };
  smooth(12 * unit);
  const amp = Math.min(5 * unit, n * 0.035), p1 = rnd() * 6.283, p2 = rnd() * 6.283, f1 = 2 + rnd() * 3, f2 = 5 + rnd() * 4;
  shift(0, n - 1, (u) => amp * sin(Math.PI * u) * (0.75 * sin(p1 + f1 * u) + 0.25 * sin(p2 + f2 * u)), false);
  const lost = this.gentle || kind === "war" ? 0 : kind === "trade" ? LOST_TRADE : LOST_BOAT;
  if (rnd() < lost && n >= 40 * unit) {
    for (let t = 0, done = false; t < 10 && !done; t++) {
      const i0 = Math.floor(n * (0.08 + rnd() * 0.4)), i1 = Math.floor(Math.min(n * 0.94, i0 + n * (0.35 + rnd() * 0.3))), turn = 0.5 + rnd() * 0.2;
      const far = Math.min(34 * unit, (i1 - i0) * (0.28 + rnd() * 0.17)), o = (rnd() < 0.5 ? -1 : 1) * (t < 6 ? far : far * 0.6);
      done = shift(i0, i1, (u) => o * (u < turn ? u / turn : (1 - u) / (1 - turn)), true);
    }
  }
  smooth(16 * unit);
  const step = kind === "boat" ? STEP_BOAT : STEP_SHIP, out = [course[0]];
  let need = step;
  for (let k = 1; k < n; k++) {
    const dx = X[k] - X[k - 1], dy = Y[k] - Y[k - 1], l = hypot(dx, dy);
    let at = need;
    for (; at <= l; at += step) {
      const x2 = ring(s, Math.round(X[k - 1] + dx * at / l)), y = Math.round(Y[k - 1] + dy * at / l), c = y * w + x2;
      out.push(clear[c] ? c : Math.round(Y[k]) * w + ring(s, Math.round(X[k])));
    }
    need = at - l;
  }
  if (out[out.length - 1] !== course[n - 1]) out.push(course[n - 1]);
  return Int32Array.from(out);
}
function processCourses(budget) {
  const s = this.shipGrid();
  while (this.routeJobs.length && budget > 0) {
    if (!this.routeJobs[0].course) {
      let bi = 0, bd = Infinity;
      this.routeJobs.forEach((q2, i2) => {
        const d = this.coarseDist(q2.from, q2.to);
        if (d < bd) {
          bd = d;
          bi = i2;
        }
      });
      if (bi) {
        const [q2] = this.routeJobs.splice(bi, 1);
        this.routeJobs.unshift(q2);
      }
    }
    const q = this.routeJobs[0], j = q.course ??= this.startCourse(s, q.from, q.to, this.options.seed + (q.variant ?? 0)), before = j.spent;
    const r = this.searchCourse(s, j, budget);
    if (r === void 0) return;
    budget -= j.spent - before + 1;
    this.routeJobs.shift();
    if (this.routes.size > 4e3) this.routes.clear();
    this.routes.set(q.key, r);
  }
}
function tradeCourse(from, to) {
  const v = hash2(this.options.seed, this.nextShipId, from) % COURSE_VARIANTS;
  const r = this.route(from, to, v);
  if (r !== void 0) return r;
  for (let k = 0; k < COURSE_VARIANTS; k++) {
    const o = this.routes.get(from + ">" + to + "#" + k);
    if (o) return o;
  }
  return void 0;
}

// src/game/sim/roads.ts
var roads_exports = {};
__export(roads_exports, {
  roadNet: () => roadNet,
  roadTrade: () => roadTrade,
  stepRoads: () => stepRoads
});
var nets = /* @__PURE__ */ new WeakMap();
function roadTrade() {
  if (this.arena || this.gentle) return false;
  return !!this.options.mp || !!this.options.relief;
}
function roadNet() {
  let n = nets.get(this);
  if (!n) nets.set(this, n = { sig: NaN, roads: [], at: -1, ok: /* @__PURE__ */ new Map() });
  let sig = this.buildings.size;
  for (const b of this.buildings.values()) sig = Math.imul(sig, 31) + b.cell * 7 + b.owner | 0;
  for (const p of this.players) for (const q of p.allies.keys()) sig = sig + Math.imul(p.id * 1031 + q, 7919) | 0;
  if (sig !== n.sig) {
    n.sig = sig;
    n.roads = weave(this, n.ok);
    n.at = -1;
  }
  if (n.at !== this.tick) {
    n.at = this.tick;
    for (const r of n.roads) r.cut = blocked(this, r);
  }
  return n.roads;
}
function stepRoads() {
  if (this.tick % 20 || !this.roadTrade()) return;
  for (const p of this.players) if (p.roadGold) p.roadGold = 0;
  for (const r of this.roadNet()) {
    if (r.cut) continue;
    const a = this.players[this.buildings.get(r.a).owner], b = this.players[this.buildings.get(r.b).owner];
    a.roadGold = (a.roadGold ?? 0) + r.gold;
    if (b !== a) b.roadGold = (b.roadGold ?? 0) + r.gold;
  }
}
function weave(g, ok) {
  const l = [...g.buildings.values()].sort((a, b) => a.cell - b.cell), W = g.W, S = g.scale, pairs = [], roads = [];
  for (let i2 = 0; i2 < l.length; i2++) for (let j = i2 + 1; j < l.length; j++) {
    const a = l[i2], b = l[j], dy = Math.floor(b.cell / W) - Math.floor(a.cell / W);
    if (dy > ROAD.far * S) break;
    const dx = g.dX(b.cell % W - a.cell % W), d2 = dx * dx + dy * dy;
    if (d2 > quad(ROAD.far * S) || a.owner !== b.owner && !g.isAllied(a.owner, b.owner)) continue;
    pairs.push([Math.sqrt(d2) / S, i2, j]);
  }
  pairs.sort((p, q) => p[0] - q[0] || p[1] - q[1] || p[2] - q[2]);
  const near2 = l.map(() => []);
  const trip = (from, to, max2) => {
    const d = /* @__PURE__ */ new Map([[from, 0]]), q = [from];
    for (let h = 0; h < q.length; h++) for (const [n, w] of near2[q[h]]) {
      const e = d.get(q[h]) + w;
      if (e <= max2 && e < (d.get(n) ?? Infinity)) {
        d.set(n, e);
        q.push(n);
      }
    }
    return d.get(to) ?? Infinity;
  };
  for (const [d, i2, j] of pairs) {
    const way = trip(i2, j, Math.max(d * 2.2, 200));
    if (way < Infinity && (way < d * 2 || d > 40)) continue;
    const a = l[i2], b = l[j], key = a.cell + "-" + b.cell;
    let good = ok.get(key);
    if (good === void 0) ok.set(key, good = passable(g, a.cell, b.cell, d));
    if (!good) continue;
    near2[i2].push([j, d]);
    near2[j].push([i2, d]);
    roads.push({ a: a.cell, b: b.cell, d, gold: worth(a, b, d), cut: false });
  }
  return roads;
}
var pull = (b) => b.type === "market" ? 0.75 : b.type === "city" || b.type === "port" ? 0.5 : 0;
var worth = (a, b, d) => (2 + 0.08 * d) * (1 + pull(a) + pull(b));
function line(g, a, b, step, see) {
  const W = g.W, x2 = a % W, y = Math.floor(a / W), dx = g.dX(b % W - x2), dy = Math.floor(b / W) - y, n = Math.max(1, Math.ceil(Math.max(Math.abs(dx), Math.abs(dy)) / step));
  for (let k = 0; k <= n; k++) if (!see((y + Math.round(dy * k / n)) * W + g.wickel(x2 + Math.round(dx * k / n)))) return false;
  return true;
}
function passable(g, a, b, d) {
  let wet = 0;
  const straight = line(g, a, b, g.scale, (c) => {
    if (g.isVoid(c)) return false;
    wet = (g.terrain[c] & 7) === T_WATER ? wet + 1 : 0;
    return wet <= ROAD.strait - 1;
  });
  return straight || d <= ROAD.bay && g.landmass[a] === g.landmass[b];
}
function blocked(g, r) {
  const o = g.buildings.get(r.a).owner, q = g.buildings.get(r.b).owner;
  return !line(g, r.a, r.b, 2 * g.scale, (c) => {
    const w = g.owner[c];
    return !w || w === o || w === q || g.isAllied(o, w) || g.isAllied(q, w);
  });
}

// src/game/sim/air.ts
var air_exports = {};
__export(air_exports, {
  airBase: () => airBase,
  airClear: () => airClear,
  airRoute: () => airRoute,
  flakDamage: () => flakDamage,
  launchPlane: () => launchPlane,
  peakMask: () => peakMask,
  planeHp: () => planeHp,
  planesOf: () => planesOf,
  stepPlanes: () => stepPlanes
});
function planesOf(pid, home = -1) {
  let n = 0;
  for (const f of this.planes) if (f.owner === pid && (home < 0 || f.home === home)) n++;
  return n;
}
function planeHp(pid) {
  return Math.round(AIR.hp * (1 + 0.5 * (this.typeLevel(pid, "airport") - 1)));
}
function flakDamage(pid) {
  return AIR.flak * (1 + 0.35 * (this.typeLevel(pid, "sam") - 1));
}
function airBase(pid, cell) {
  const p = this.players[pid];
  if (!this.running || !p?.alive) return "Noch nicht";
  if (!p.counts.airport) return this.buildable("airport") ? "Kein Flughafen" : "Abgeschaltet";
  if (cell < 0 || !this.isLand(cell)) return "Ziel auf Land w\xE4hlen";
  const t = this.owner[cell];
  if (t === pid) return "Eigenes Land";
  if (t && this.isAllied(pid, t)) return "Verb\xFCndeter";
  const x2 = cell % this.W, y = Math.floor(cell / this.W), R = AIR.range * this.scale;
  let best = -1, bd = Infinity, inRange = false;
  for (const b of this.buildings.values()) {
    if (b.type !== "airport" || b.owner !== pid) continue;
    const d = quad(this.dX(b.cell % this.W - x2)) + quad(Math.floor(b.cell / this.W) - y);
    if (d > R * R) continue;
    inRange = true;
    if (this.planesOf(pid, b.cell) >= AIR.perAirport) continue;
    if (d < bd) {
      bd = d;
      best = b.cell;
    }
  }
  if (!inRange) return "Zu weit weg";
  if (best < 0) return "Alle Flieger in der Luft";
  return best;
}
function launchPlane(pid, cell, ratio) {
  const base = this.airBase(pid, cell);
  if (typeof base === "string") return base;
  const p = this.players[pid];
  const troops = Math.floor(p.troops * (ratio ?? p.attackRatio));
  if (troops < 1) return "Zu wenig Truppen";
  let landing = cell;
  if (this.isRiver(landing)) {
    for (let r = 1; r < 6 * this.scale && this.isRiver(landing); r++) {
      for (const j of [cell - r, cell + r, cell - r * this.W, cell + r * this.W]) if (j >= 0 && j < this.N && this.isLand(j) && !this.isRiver(j)) {
        landing = j;
        break;
      }
    }
    if (this.isRiver(landing)) return "Ziel auf Land w\xE4hlen";
  }
  const path6 = this.airRoute(base, landing);
  p.troops -= troops;
  const hp = this.planeHp(pid);
  this.planes.push({ id: this.nextPlaneId++, owner: pid, troops, path: path6, wp: 1, x: path6[0], y: path6[1], hp, maxHp: hp, landing, home: base });
  this.events.push({ kind: "plane", owner: pid, landing });
  if (p.isBot) this.botPlanes++;
  return null;
}
function peakMask() {
  if (this.peaks) return this.peaks;
  const W = this.W, H = this.H, N = this.N, t = this.terrain, rund = this.rund;
  const d = new Uint8Array(N);
  for (let y = 0; y < H; y++) for (let x2 = 0; x2 < W; x2++) {
    const i2 = y * W + x2;
    if ((t[i2] & 7) !== T_MOUNTAIN || t[i2] & RIVER_BIT) {
      d[i2] = 0;
      continue;
    }
    let v = 255;
    if (x2 > 0) v = Math.min(v, d[i2 - 1] + 1);
    else if (!rund) v = 1;
    if (y > 0) {
      v = Math.min(v, d[i2 - W] + 1);
      if (x2 > 0) v = Math.min(v, d[i2 - W - 1] + 1);
      if (x2 < W - 1) v = Math.min(v, d[i2 - W + 1] + 1);
    } else v = 1;
    d[i2] = Math.min(255, v);
  }
  for (let y = H - 1; y >= 0; y--) for (let x2 = W - 1; x2 >= 0; x2--) {
    const i2 = y * W + x2;
    if (!d[i2]) continue;
    let v = d[i2];
    if (x2 < W - 1) v = Math.min(v, d[i2 + 1] + 1);
    else if (!rund) v = 1;
    if (y < H - 1) {
      v = Math.min(v, d[i2 + W] + 1);
      if (x2 < W - 1) v = Math.min(v, d[i2 + W + 1] + 1);
      if (x2 > 0) v = Math.min(v, d[i2 + W - 1] + 1);
    } else v = 1;
    d[i2] = v;
  }
  const need = 4 * this.scale, out = new Uint8Array(N);
  for (let i2 = 0; i2 < N; i2++) if (d[i2] >= need) out[i2] = 1;
  return this.peaks = out;
}
function airClear(x0, y0, x1, y1) {
  const pk = this.peakMask();
  const n = Math.ceil(hypot(x1 - x0, y1 - y0) * 1.5) + 1;
  for (let k = 0; k <= n; k++) {
    const c = this.feld(Math.floor(x0 + (x1 - x0) * k / n), Math.floor(y0 + (y1 - y0) * k / n));
    if (c >= 0 && pk[c]) return false;
  }
  return true;
}
function airRoute(from, to) {
  const W = this.W, sx = from % W + 0.5, sy = Math.floor(from / W) + 0.5, tx = sx + this.dX(to % W + 0.5 - sx), ty = Math.floor(to / W) + 0.5;
  if (this.airClear(sx, sy, tx, ty)) return [sx, sy, tx, ty];
  const pk = this.peakMask(), B = 2 * this.scale, pad = 40 * this.scale;
  const links = Math.floor((Math.min(sx, tx) - pad) / B), rechts = Math.floor((Math.max(sx, tx) + pad) / B);
  const x0 = this.rund ? links : Math.max(0, links), y0 = Math.max(0, Math.floor((Math.min(sy, ty) - pad) / B));
  const x1 = this.rund ? rechts : Math.min(Math.floor((W - 1) / B), rechts), y1 = Math.min(Math.floor((this.H - 1) / B), Math.floor((Math.max(sy, ty) + pad) / B));
  const gw = x1 - x0 + 1, gh = y1 - y0 + 1, gn = gw * gh;
  const blocked2 = new Uint8Array(gn);
  for (let gy = 0; gy < gh; gy++) for (let gx = 0; gx < gw; gx++) {
    let hit = 0;
    for (let yy = (gy + y0) * B; yy < (gy + y0 + 1) * B && !hit; yy++) for (let xx = (gx + x0) * B; xx < (gx + x0 + 1) * B; xx++) {
      const c = this.feld(xx, yy);
      if (c >= 0 && pk[c]) {
        hit = 1;
        break;
      }
    }
    blocked2[gy * gw + gx] = hit;
  }
  const gi = (x2, y) => (Math.floor(y / B) - y0) * gw + (Math.floor(x2 / B) - x0);
  const start = gi(sx, sy), goal = gi(tx, ty);
  blocked2[start] = 0;
  blocked2[goal] = 0;
  const gs = new Float32Array(gn).fill(Infinity), prev = new Int32Array(gn).fill(-1), done = new Uint8Array(gn);
  const gxOf = (i3) => i3 % gw, gyOf = (i3) => Math.floor(i3 / gw);
  const hcost = (i3) => {
    const dx = Math.abs(gxOf(i3) - gxOf(goal)), dy = Math.abs(gyOf(i3) - gyOf(goal));
    return Math.max(dx, dy) + 0.414 * Math.min(dx, dy);
  };
  const heap = [], key = [];
  const push = (i3, k) => {
    heap.push(i3);
    key.push(k);
    let c = heap.length - 1;
    while (c > 0) {
      const p = c - 1 >> 1;
      if (key[p] <= key[c]) break;
      [heap[p], heap[c]] = [heap[c], heap[p]];
      [key[p], key[c]] = [key[c], key[p]];
      c = p;
    }
  };
  const pop = () => {
    const top = heap[0];
    const li = heap.pop(), lk = key.pop();
    if (heap.length) {
      heap[0] = li;
      key[0] = lk;
      let c = 0;
      for (; ; ) {
        const l = 2 * c + 1, r = l + 1;
        let m = c;
        if (l < heap.length && key[l] < key[m]) m = l;
        if (r < heap.length && key[r] < key[m]) m = r;
        if (m === c) break;
        [heap[m], heap[c]] = [heap[c], heap[m]];
        [key[m], key[c]] = [key[c], key[m]];
        c = m;
      }
    }
    return top;
  };
  gs[start] = 0;
  push(start, hcost(start));
  while (heap.length) {
    const c = pop();
    if (done[c]) continue;
    done[c] = 1;
    if (c === goal) break;
    const cx = gxOf(c), cy = gyOf(c);
    for (let dy = -1; dy <= 1; dy++) for (let dx = -1; dx <= 1; dx++) {
      if (!dx && !dy) continue;
      const nx = cx + dx, ny = cy + dy;
      if (nx < 0 || ny < 0 || nx >= gw || ny >= gh) continue;
      const n = ny * gw + nx;
      if (blocked2[n] || done[n]) continue;
      const ng = gs[c] + (dx && dy ? 1.414 : 1);
      if (ng < gs[n]) {
        gs[n] = ng;
        prev[n] = c;
        push(n, ng + hcost(n));
      }
    }
  }
  if (prev[goal] < 0) return [sx, sy, tx, ty];
  const pts = [];
  for (let c = goal; c >= 0; c = prev[c]) pts.push([(gxOf(c) + x0 + 0.5) * B, (gyOf(c) + y0 + 0.5) * B]);
  pts.reverse();
  pts[0] = [sx, sy];
  pts[pts.length - 1] = [tx, ty];
  const out = [sx, sy];
  let i2 = 0;
  while (i2 < pts.length - 1) {
    let j = pts.length - 1;
    while (j > i2 + 1 && !this.airClear(pts[i2][0], pts[i2][1], pts[j][0], pts[j][1])) j--;
    out.push(pts[j][0], pts[j][1]);
    i2 = j;
  }
  return out;
}
function stepPlanes() {
  if (!this.planes.length) return;
  const R = SAM.range * this.scale, W = this.W;
  const sams = [...this.buildings.values()].filter((b) => b.type === "sam");
  for (const f of this.planes) {
    if (!this.players[f.owner].alive) {
      f.wp = -1;
      continue;
    }
    let move = AIR.speed * this.scale * (f.down !== void 0 ? 0.6 : 1);
    while (move > 0 && f.wp * 2 < f.path.length) {
      const nx = f.path[f.wp * 2], ny = f.path[f.wp * 2 + 1];
      const d = hypot(nx - f.x, ny - f.y);
      if (d <= move) {
        f.x = nx;
        f.y = ny;
        move -= d;
        f.wp++;
      } else {
        f.x += (nx - f.x) / d * move;
        f.y += (ny - f.y) / d * move;
        move = 0;
      }
    }
    const here = Math.min(this.N - 1, Math.max(0, Math.floor(f.y) * W + Math.floor(this.wickel(f.x))));
    if (f.down === void 0 && !f.aa) {
      const n = f.path.length;
      const from = this.towerFires(f.owner, f.path[n - 2] - 0.5, f.path[n - 1] - 0.5, f.x - 0.5, f.y - 0.5);
      if (from >= 0) {
        f.aa = { from, hit: this.tick + AA_TICKS };
        this.events.push({ kind: "towerFire", owner: f.owner, cell: here });
      }
    }
    if (f.aa && f.down === void 0) {
      if (this.tick >= f.aa.hit) {
        this.events.push({ kind: "towerStop", owner: f.owner, cell: here, what: "plane" });
        f.wp = -1;
      }
      continue;
    }
    if (f.down !== void 0) {
      if (--f.down <= 0 || f.wp * 2 >= f.path.length) {
        this.events.push({ kind: "planeDown", owner: f.owner, cell: here, by: f.shotBy ?? 0 });
        f.wp = -1;
      }
      continue;
    }
    for (const b of sams) {
      if (b.owner === f.owner || this.isAllied(b.owner, f.owner) || (b.flakAt ?? 0) > this.tick) continue;
      const bx = b.cell % W + 0.5, by = Math.floor(b.cell / W) + 0.5;
      if (quad(this.dX(bx - f.x)) + quad(by - f.y) > R * R) continue;
      b.flakAt = this.tick + Math.round(AIR.flakCooldown * TICKS_PER_SECOND);
      f.hp -= this.flakDamage(b.owner);
      this.events.push({ kind: "planeHit", owner: f.owner, by: b.owner, cell: here, sam: b.cell });
      if (f.hp <= 0) {
        f.down = 3 * TICKS_PER_SECOND;
        f.shotBy = b.owner;
        break;
      }
    }
    if (f.down !== void 0) continue;
    if (f.wp * 2 >= f.path.length) {
      const target = this.owner[f.landing];
      if (target === f.owner) this.players[f.owner].troops += f.troops;
      else if (target && this.isAllied(f.owner, target)) this.players[f.owner].troops += f.troops;
      else {
        const cost = this.cellCost(f.landing, f.owner, target);
        if (f.troops > cost) {
          this.capture(f.landing, f.owner, target);
          this.launchAttack(f.owner, target, f.troops - cost, f.landing);
        }
      }
      f.wp = -1;
    }
  }
  this.planes = this.planes.filter((f) => f.wp >= 0);
}

// src/game/sim/warships.ts
var warships_exports = {};
__export(warships_exports, {
  canLaunchWarship: () => canLaunchWarship,
  canMoveWarship: () => canMoveWarship,
  canRecallWarship: () => canRecallWarship,
  easyTurn: () => easyTurn,
  launchWarship: () => launchWarship,
  moveWarship: () => moveWarship,
  nearestPort: () => nearestPort,
  recallWarship: () => recallWarship,
  setTrade: () => setTrade,
  stepShips: () => stepShips,
  warCourse: () => warCourse,
  warshipOfPort: () => warshipOfPort,
  warshipsOf: () => warshipsOf
});
function warshipsOf(pid) {
  let n = 0;
  for (const s of this.ships) if (s.kind === "war" && s.owner === pid) n++;
  return n;
}
function canLaunchWarship(pid, port) {
  if (!this.running) return "Noch nicht";
  if (!this.rules.warships) return "Abgeschaltet";
  const b = this.buildings.get(port), p = this.players[pid];
  if (!b || b.type !== "port" || b.owner !== pid) return "Kein eigener Hafen";
  if (this.portWater(port) < 0) return "Kein Meerzugang";
  if (this.warshipsOf(pid) >= p.counts.port) return "H\xF6chstens 1 je Hafen";
  if (p.gold < WARSHIP.cost) return "Zu wenig Gold";
  return null;
}
function launchWarship(pid, port) {
  if (this.canLaunchWarship(pid, port)) return false;
  this.players[pid].gold -= WARSHIP.cost;
  const at = this.portWater(port);
  this.ships.push({
    id: this.nextShipId++,
    kind: "war",
    owner: pid,
    home: port,
    at,
    path: null,
    pos: 0,
    speed: WARSHIP.speed,
    dest: -1,
    value: 0,
    hp: WARSHIP.hp,
    state: "patrol",
    reload: 0,
    goal: -1,
    stuck: 0,
    station: -1
  });
  this.events.push({ kind: "warship", owner: pid, port });
  return true;
}
function setTrade(pid, port, on) {
  const b = this.buildings.get(port);
  if (!this.rules.trade || !b || b.type !== "port" || b.owner !== pid) return false;
  b.tradeOff = !on;
  if (on) b.tradeAt = Math.min(b.tradeAt ?? 0, this.tick + 20);
  return true;
}
function warshipOfPort(pid, port) {
  for (const s of this.ships) if (s.kind === "war" && s.owner === pid && s.home === port && s.hp > 0) return s;
  return null;
}
function canRecallWarship(pid, port) {
  const s = this.warshipOfPort(pid, port);
  if (!s) return "Kein Kriegsschiff";
  if (s.state === "return") return "Schon auf dem Heimweg";
  if (s.state === "repair") return "Wird repariert";
  return null;
}
function recallWarship(pid, port) {
  if (this.canRecallWarship(pid, port)) return false;
  const s = this.warshipOfPort(pid, port);
  s.state = "return";
  s.path = null;
  s.pos = 0;
  return true;
}
function canMoveWarship(pid, port, cell) {
  const s = this.warshipOfPort(pid, port);
  if (!s) return "Kein Kriegsschiff";
  if (cell < 0 || cell >= this.N) return "Kein Ziel";
  const c = this.coarseOf(cell);
  if (!this.sea()[c]) return "Nur aufs Meer";
  if (this.seaRegion(c) !== this.seaRegion(s.at)) return "Anderes Gew\xE4sser";
  return null;
}
function moveWarship(pid, port, cell) {
  if (this.canMoveWarship(pid, port, cell)) return false;
  const s = this.warshipOfPort(pid, port);
  s.station = this.coarseOf(cell);
  s.goal = -1;
  s.stuck = 0;
  if (s.state === "patrol" || s.state === "move") {
    s.state = "move";
    s.path = null;
    s.pos = 0;
  }
  return true;
}
function nearestPort(pid, at) {
  let best = -1, bd = Infinity;
  const region = this.seaRegion(at);
  for (const b of this.buildings.values()) {
    if (b.type !== "port" || b.owner !== pid) continue;
    const w = this.portWater(b.cell);
    if (w < 0 || this.seaRegion(w) !== region) continue;
    const d = this.coarseDist(w, at);
    if (d < bd) {
      bd = d;
      best = b.cell;
    }
  }
  return best;
}
function easyTurn(s, c) {
  const CW = this.CW, x2 = s.at % CW, y = s.at / CW | 0, dx = this.dXgrob(c % CW - x2), dy = (c / CW | 0) - y;
  if (dx * dx + dy * dy < quad(WARSHIP.patrol * 0.4)) return false;
  if (s.from === void 0 || s.from === s.at) return true;
  const vx = this.dXgrob(x2 - s.from % CW), vy = y - (s.from / CW | 0);
  return vx * dx + vy * dy > -0.2 * hypot(vx, vy) * hypot(dx, dy);
}
function warCourse(s, r) {
  return this.sail(this.shipGrid(), r, s.id * 7919 + this.tick, "war");
}
function stepShips() {
  const R_PATROL_MAX = WARSHIP.patrol * 4;
  if (!this.ships.length) {
    this.shots = [];
    return;
  }
  const sea2 = this.sea(), CW = this.CW, CH = this.CH;
  for (const s of this.ships) {
    if (s.hp <= 0) continue;
    if (!this.players[s.owner].alive) {
      s.hp = 0;
      continue;
    }
    if (s.kind === "trade") {
      s.pos += s.speed;
      const idx = Math.floor(s.pos);
      if (idx >= s.path.length - 1) {
        const d = this.buildings.get(s.dest);
        if (d && d.type === "port" && (d.owner === s.owner || this.isAllied(s.owner, d.owner))) {
          this.players[s.owner].gold += s.value;
          if (d.owner !== s.owner) this.players[d.owner].gold += s.value;
          this.events.push({ kind: "trade", owner: s.owner, partner: d.owner, value: s.value, cell: d.cell });
        }
        s.hp = 0;
      } else s.at = s.path[idx];
      continue;
    }
    const hb = s.home >= 0 ? this.buildings.get(s.home) : void 0;
    if (!hb || hb.type !== "port" || hb.owner !== s.owner) s.home = this.nearestPort(s.owner, s.at);
    const homeW = s.home >= 0 ? this.portWater(s.home) : -1;
    const station = s.station ?? -1;
    if ((s.state === "patrol" || s.state === "move") && homeW >= 0) {
      const far = this.coarseDist(s.at, homeW) > WARSHIP.patrol * 0.6;
      if (s.hp <= WARSHIP.hp * 0.25 || far && s.hp <= WARSHIP.hp * 0.5) {
        s.state = "return";
        s.path = null;
        s.pos = 0;
      }
    }
    if (s.state === "patrol" && station >= 0 && this.coarseDist(s.at, station) > WARSHIP.patrol * 1.2) {
      s.state = "move";
      s.path = null;
      s.pos = 0;
    }
    if (s.state === "return") {
      if (homeW < 0) s.state = "patrol";
      else if (!s.path) {
        if (s.at === homeW) {
          s.state = "repair";
        } else {
          const r = this.route(s.at, homeW);
          if (r === null) s.state = "patrol";
          else if (r) {
            s.path = this.warCourse(s, r);
            s.pos = 0;
          }
        }
      } else {
        s.pos += s.speed * 1.2;
        const idx = Math.floor(s.pos);
        if (idx >= s.path.length - 1) {
          s.at = s.path[s.path.length - 1];
          s.path = null;
          s.pos = 0;
          s.state = "repair";
        } else s.at = s.path[idx];
      }
    } else if (s.state === "move") {
      if (station < 0) s.state = "patrol";
      else if (!s.path) {
        if (s.at === station) s.state = "patrol";
        else {
          const r = this.route(s.at, station);
          if (r === null) {
            s.station = -1;
            s.state = "patrol";
          } else if (r) {
            s.path = this.warCourse(s, r);
            s.pos = 0;
          }
        }
      } else {
        s.pos += s.speed;
        const idx = Math.floor(s.pos);
        if (idx >= s.path.length - 1) {
          s.at = s.path[s.path.length - 1];
          s.path = null;
          s.pos = 0;
          s.state = "patrol";
          s.goal = -1;
        } else s.at = s.path[idx];
      }
    } else if (s.state === "repair") {
      s.hp = Math.min(WARSHIP.hp, s.hp + WARSHIP.hp * WARSHIP.repair / TICKS_PER_SECOND);
      if (s.hp >= WARSHIP.hp) {
        s.state = "patrol";
        s.pos = 0;
      }
    } else {
      let center = station >= 0 ? station : homeW >= 0 ? homeW : s.at;
      if (this.seaRegion(center) !== this.seaRegion(s.at)) center = s.at;
      const nearCenter = this.coarseDist(s.at, center) <= WARSHIP.patrol * 1.2;
      if (s.path) {
        s.pos += s.speed;
        const idx = Math.floor(s.pos);
        if (idx >= s.path.length - 1) {
          s.at = s.path[s.path.length - 1];
          s.from = s.path[Math.max(0, s.path.length - 9)];
          s.path = null;
          s.pos = 0;
          s.goal = -1;
        } else s.at = s.path[idx];
      } else {
        if (s.goal < 0 || s.goal === s.at) {
          s.stuck = 0;
          s.goal = -1;
          const cx = center % CW, cy = center / CW | 0, R = WARSHIP.patrol;
          for (let t = 0; t < 20; t++) {
            const a = this.rng() * Math.PI * 2, d = R * Math.sqrt(this.rng());
            let x2 = cx + Math.round(cos(a) * d);
            const y = cy + Math.round(sin(a) * d);
            if (this.rund) x2 = (x2 + CW) % CW;
            if (x2 < 0 || y < 0 || x2 >= CW || y >= CH) continue;
            const c = y * CW + x2;
            if (c === s.at || !sea2[c] || this.seaRegion(c) !== this.seaRegion(s.at)) continue;
            if (t < 14 && !this.easyTurn(s, c)) continue;
            s.goal = c;
            break;
          }
        }
        if (s.goal >= 0) {
          const r = this.route(s.at, s.goal);
          if (r === null || r && nearCenter && r.length > R_PATROL_MAX) s.goal = -1;
          else if (r) {
            s.path = this.warCourse(s, r);
            s.pos = 0;
          }
        }
      }
    }
    if (this.tick < s.reload) continue;
    const ax = s.at % CW, ay = s.at / CW | 0, R2 = WARSHIP.range * WARSHIP.range;
    const hostile = (o) => o !== s.owner && !this.isAllied(s.owner, o);
    let tWar = null, tTrade = null, tBoat = null;
    let dWar = R2 + 1, dTrade = R2 + 1, dBoat = R2 + 1;
    for (const t of this.ships) {
      if (t === s || t.hp <= 0 || !hostile(t.owner)) continue;
      const d = quad(this.dXgrob(t.at % CW - ax)) + quad((t.at / CW | 0) - ay);
      if (d > R2) continue;
      if (t.kind === "war") {
        if (d < dWar) {
          dWar = d;
          tWar = t;
        }
      } else if (d < dTrade) {
        dTrade = d;
        tTrade = t;
      }
    }
    if (!tWar) for (const b of this.boats) {
      if (b.pos < 0 || !hostile(b.owner)) continue;
      const c = this.coarseOf(b.path[Math.min(b.path.length - 1, Math.floor(b.pos))]);
      const d = quad(this.dXgrob(c % CW - ax)) + quad((c / CW | 0) - ay);
      if (d <= R2 && d < dBoat) {
        dBoat = d;
        tBoat = b;
      }
    }
    const from = this.fineOf(s.at);
    if (tWar) {
      s.reload = this.tick + WARSHIP.reload;
      tWar.hp -= WARSHIP.damage;
      this.shots.push({ from, to: this.fineOf(tWar.at), until: this.tick + 3 });
      if (tWar.hp <= 0) this.events.push({ kind: "sunk", by: s.owner, owner: tWar.owner, ship: "war", cell: this.fineOf(tWar.at) });
    } else if (tBoat) {
      s.reload = this.tick + WARSHIP.reload;
      const cell = tBoat.path[Math.min(tBoat.path.length - 1, Math.floor(tBoat.pos))];
      tBoat.pos = -1;
      this.shots.push({ from, to: cell, until: this.tick + 3 });
      this.events.push({ kind: "sunk", by: s.owner, owner: tBoat.owner, ship: "troop", cell });
    } else if (tTrade) {
      s.reload = this.tick + WARSHIP.reload;
      tTrade.hp = 0;
      this.players[s.owner].gold += tTrade.value * 0.5;
      this.shots.push({ from, to: this.fineOf(tTrade.at), until: this.tick + 3 });
      this.events.push({ kind: "sunk", by: s.owner, owner: tTrade.owner, ship: "trade", cell: this.fineOf(tTrade.at) });
    }
  }
  this.ships = this.ships.filter((s) => s.hp > 0);
  this.shots = this.shots.filter((x2) => x2.until >= this.tick);
}

// src/game/sim/save.ts
var save_exports = {};
__export(save_exports, {
  save: () => save,
  saveRoh: () => saveRoh
});
function saveRoh() {
  const o = this.owner;
  const vorn = JSON.stringify({
    v: 1,
    options: this.options,
    tick: this.tick,
    phase: this.phase,
    spawnTicks: this.spawnTicks,
    winner: this.winner,
    human: this.human,
    spectate: this.spectate,
    decided: this.decided,
    endless: this.endless,
    won: this.won || void 0,
    rng: this.rng.state(),
    ids: [this.nextAttackId, this.nextBoatId, this.nextMissileId, this.nextShipId, this.stampId]
  });
  const hinten = JSON.stringify({
    craters: this.craters.length ? this.craters.map((c) => [c.cell, c.r, +c.nuke, c.tick]) : void 0,
    players: enc(this.players),
    buildings: enc([...this.buildings.values()]),
    attacks: enc(this.attacks),
    boats: enc(this.boats),
    missiles: enc(this.missiles),
    ships: enc(this.ships),
    planes: enc(this.planes),
    nextPlaneId: this.nextPlaneId,
    botBoats: this.botBoats,
    botPlanes: this.botPlanes,
    offers: this.offers,
    recentBuilds: this.recentBuilds,
    towers: this.towers,
    flags: this.flags,
    // laufende Seeweg-Suchen beginnen nach dem Laden von vorn
    plans: this.plans.map((p) => ({ pid: p.pid, landing: p.landing, body: p.body, troops: p.troops }))
  });
  return { vorn, hinten, owner: new Uint8Array(o.buffer, o.byteOffset, o.byteLength).slice(), scorched: this.scorched.slice() };
}
function save() {
  const r = this.saveRoh();
  return saveText(r, deflateSync(r.owner), deflateSync(r.scorched));
}

// src/game/sim/rund.ts
var rund_exports = {};
__export(rund_exports, {
  dX: () => dX,
  dXgrob: () => dXgrob,
  feld: () => feld,
  mitteX: () => mitteX,
  wickel: () => wickel,
  zaehleRund: () => zaehleRund
});
function wickel(x2) {
  return this.rund ? x2 - Math.floor(x2 / this.W) * this.W : x2;
}
function dX(d) {
  if (!this.rund) return d;
  const W = this.W, h = W / 2;
  while (d > h) d -= W;
  while (d < -h) d += W;
  return d;
}
function dXgrob(d) {
  if (!this.rund) return d;
  const W = this.CW, h = W / 2;
  return d > h ? d - W : d < -h ? d + W : d;
}
function feld(x2, y) {
  if (y < 0 || y >= this.H) return -1;
  if (this.rund) x2 = this.wickel(x2);
  else if (x2 < 0 || x2 >= this.W) return -1;
  return y * this.W + x2;
}
var tafel = null;
function kreis(W) {
  if (tafel?.W !== W) {
    const c = new Int32Array(W), s = new Int32Array(W);
    for (let x2 = 0; x2 < W; x2++) {
      const a = (x2 + 0.5) / W * 2 * Math.PI;
      c[x2] = Math.round(cos(a) * 1e3);
      s[x2] = Math.round(sin(a) * 1e3);
    }
    tafel = { W, c, s };
  }
  return tafel;
}
function zaehleRund(p, x2, d) {
  const k = kreis(this.W);
  p.sumC = (p.sumC ?? 0) + d * k.c[x2];
  p.sumS = (p.sumS ?? 0) + d * k.s[x2];
}
function mitteX(p) {
  if (!this.rund) return p.sumX / p.territory;
  const c = p.sumC ?? 0, s = p.sumS ?? 0;
  if (!c && !s) return p.sumX / p.territory;
  return this.wickel(atan2(s, c) / (2 * Math.PI) * this.W - 0.5);
}

// src/game/szenario.ts
var SZENARIO_FORMAT = 1;
var MAX_REICHE = 60;
var NAME_LAENGE = 24;
var STAEMME_WERTE = [0, 10, 25, 50];
function entpackeLand(text2, n, reiche) {
  const land = new Uint8Array(n);
  let i2 = 0;
  for (const t of text2 ? text2.split(",") : []) {
    const m = /^([0-9a-z]{1,6})(?:\.([0-9a-z]{1,2}))?$/.exec(t);
    const lang = m ? parseInt(m[1], 36) : 0, v = m?.[2] ? parseInt(m[2], 36) : 0;
    if (!m || !lang || i2 + lang > n || v > reiche) throw new Error("szenario-defekt");
    if (v) land.fill(v, i2, i2 + lang);
    i2 += lang;
  }
  return land;
}
var text = (v, max2) => typeof v === "string" ? v.replace(/[\u0000-\u001f\u007f\u200b-\u200f\u2028-\u202e\u2066-\u2069]/g, " ").replace(/\s+/g, " ").trim().slice(0, max2).trim() : "";
var zahl = (v, min, max2, sonst) => typeof v === "number" && Number.isFinite(v) ? Math.min(max2, Math.max(min, Math.round(v))) : sonst;
var wahl = (v, werte2, sonst) => werte2.includes(v) ? v : sonst;
var ohneZiel = (r) => {
  const { target: _, ...rest } = r;
  return rest;
};
function pruefeSzenario(roh) {
  const o = roh && typeof roh === "object" ? roh : {};
  if (o.frangor !== "szenario" || typeof o.v !== "number") throw new Error("szenario-fremd");
  if (o.v > SZENARIO_FORMAT) throw new Error("szenario-neuer");
  const w = zahl(o.w, 1, 8192, 0), h = zahl(o.h, 1, 8192, 0), liste2 = Array.isArray(o.reiche) ? o.reiche : [];
  if (!w || !h || w * h > 8e6 || typeof o.karte !== "string" || !/^[a-z0-9_-]{1,40}$/i.test(o.karte) || typeof o.land !== "string" || !liste2.length || liste2.length > MAX_REICHE) throw new Error("szenario-defekt");
  const reiche = liste2.map((x2, i2) => {
    const r = x2 && typeof x2 === "object" ? x2 : {}, f = Array.isArray(r.farbe) ? r.farbe : [];
    return { name: text(r.name, NAME_LAENGE) || `Reich ${i2 + 1}`, farbe: [zahl(f[0], 0, 255, 120), zahl(f[1], 0, 255, 120), zahl(f[2], 0, 255, 120)], stufe: zahl(r.stufe, 0, 3, 1), heer: zahl(r.heer, 5, 100, 50), gold: zahl(r.gold, 0, 1e8, 0) };
  });
  const n = reiche.length, nr = (v) => Number.isInteger(v) && v >= 1 && v <= n;
  entpackeLand(o.land, w * h, n);
  const arten = new Set(BUILDINGS.map((b) => b.type)), felder = /* @__PURE__ */ new Set(), bauten = [];
  for (const b of Array.isArray(o.bauten) ? o.bauten.slice(0, 5e3) : []) {
    if (!Array.isArray(b) || !Number.isInteger(b[0]) || b[0] < 0 || b[0] >= w * h || felder.has(b[0]) || !arten.has(b[1])) continue;
    felder.add(b[0]);
    bauten.push([b[0], b[1]]);
  }
  const paare = /* @__PURE__ */ new Set(), buendnisse = [];
  for (const b of Array.isArray(o.buendnisse) ? o.buendnisse.slice(0, 4e3) : []) {
    if (!Array.isArray(b) || !nr(b[0]) || !nr(b[1]) || b[0] === b[1]) continue;
    const x2 = Math.min(b[0], b[1]), y = Math.max(b[0], b[1]);
    if (!paare.has(x2 * 100 + y)) {
      paare.add(x2 * 100 + y);
      buendnisse.push([x2, y]);
    }
  }
  return {
    frangor: "szenario",
    v: SZENARIO_FORMAT,
    id: typeof o.id === "string" && /^[a-z0-9-]{4,40}$/.test(o.id) ? o.id : "",
    name: text(o.name, 40) || "Szenario",
    text: text(o.text, 400),
    von: text(o.von, 24),
    karte: o.karte,
    w,
    h,
    reiche,
    land: o.land,
    bauten,
    buendnisse,
    du: nr(o.du) ? o.du : 1,
    sieg: zahl(typeof o.sieg === "number" ? o.sieg * 100 : 0, 30, 95, 80) / 100,
    staemme: wahl(o.staemme, STAEMME_WERTE, 0),
    regeln: ohneZiel(ruleChanges(o.regeln)),
    geaendert: zahl(o.geaendert, 0, 864e13, 0)
  };
}
function landZahlen(sz) {
  const out = new Array(sz.reiche.length + 1).fill(0);
  for (const v of entpackeLand(sz.land, sz.w * sz.h, sz.reiche.length)) out[v]++;
  return out;
}
function spielbareReiche(sz) {
  const l = landZahlen(sz);
  return sz.reiche.map((_, i2) => i2 + 1).filter((i2) => l[i2] > 0);
}
var istSpielbar = (sz) => {
  const n = spielbareReiche(sz).length;
  return n > 1 || n === 1 && sz.staemme > 0;
};

// src/game/sim/szenario.ts
function szenarioNummer(nr, plaetze) {
  const i2 = plaetze.indexOf(nr);
  return i2 >= 0 ? i2 + 1 : nr + plaetze.filter((p) => p > nr).length;
}
function szenarioPlaetze(sz, wuensche) {
  const frei = spielbareReiche(sz).sort((a, b) => Number(b === sz.du) - Number(a === sz.du) || a - b), out = wuensche.map(() => 0);
  if (wuensche.length > frei.length) return null;
  const nimm = (i2, nr) => {
    out[i2] = nr;
    frei.splice(frei.indexOf(nr), 1);
  };
  wuensche.forEach((w, i2) => {
    if (frei.includes(w)) nimm(i2, w);
  });
  out.forEach((nr, i2) => {
    if (!nr) nimm(i2, frei[0]);
  });
  return out;
}
function setzeSzenario(sz, plaetze, namen) {
  if (sz.w !== this.W || sz.h !== this.H) throw new Error("szenario-karte");
  const land = entpackeLand(sz.land, this.N, sz.reiche.length), spiel = plaetze.length > 0;
  this.buildings.clear();
  for (let i2 = 0; i2 < this.N; i2++) if (this.owner[i2]) this.setOwner(i2, 0);
  this.players.length = 1;
  const stelle = sz.reiche.map((_, i2) => i2 + 1).sort((a, b) => szenarioNummer(a, plaetze) - szenarioNummer(b, plaetze));
  for (const nr of stelle) {
    const r = sz.reiche[nr - 1], mensch = plaetze.indexOf(nr), p = this.makePlayer(this.players.length, namen?.[mensch]?.slice(0, 16) || r.name, [...r.farbe], mensch < 0, mensch < 0 ? r.stufe : 0);
    this.players.push(p);
    p.spawned = true;
    p.gold = r.gold + (spiel ? this.rules.startGold : 0);
  }
  this.human = spiel && !namen ? 1 : 0;
  for (let i2 = 0; i2 < this.N; i2++) if (land[i2] && this.terrain[i2] !== T_WATER && !(this.terrain[i2] & RIVER_BIT)) this.setOwner(i2, szenarioNummer(land[i2], plaetze));
  for (const [cell, type] of sz.bauten) {
    const pid = this.owner[cell];
    if (!pid || this.siteProblem(pid, cell, type)) continue;
    this.buildings.set(cell, { type, cell, owner: pid, ready: 0, tradeAt: 50 });
    this.players[pid].counts[type]++;
  }
  this.recountBuildings();
  if (this.rules.alliances) for (const [a, b] of sz.buendnisse) {
    const x2 = szenarioNummer(a, plaetze), y = szenarioNummer(b, plaetze), bis = this.rules.allianceTime ? this.rules.allianceTime * TICKS_PER_SECOND : Number.MAX_SAFE_INTEGER;
    this.players[x2].allies.set(y, bis);
    this.players[y].allies.set(x2, bis);
  }
  for (const nr of stelle) {
    const p = this.players[szenarioNummer(nr, plaetze)];
    p.troops = p.territory ? Math.round(this.maxTroops(p) * sz.reiche[nr - 1].heer / 100) : 0;
    p.conquered = p.lost = 0;
    if (spiel && !p.territory) p.alive = false;
  }
}

// src/game/sim/farben.ts
var linear = (c) => {
  const v = c / 255;
  return v <= 0.04045 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4;
};
var gamma = (v) => 255 * (v <= 31308e-7 ? 12.92 * v : 1.055 * v ** (1 / 2.4) - 0.055);
function lab(r, g, b) {
  const l = Math.cbrt(0.4122214708 * r + 0.5363325363 * g + 0.0514459929 * b), m = Math.cbrt(0.2119034982 * r + 0.6806995451 * g + 0.1073969566 * b), s = Math.cbrt(0.0883024619 * r + 0.2817188376 * g + 0.6299787005 * b);
  return [0.2104542553 * l + 0.793617785 * m - 0.0040720468 * s, 1.9779984951 * l - 2.428592205 * m + 0.4505937099 * s, 0.0259040371 * l + 0.7825457675 * m - 0.808675766 * s];
}
var ROTBLIND = (r, g, b) => {
  const y = 0.11238 * r + 0.88762 * g;
  return [y, y, Math.max(0, 401e-5 * r - 401e-5 * g + b)];
};
var GRUENBLIND = (r, g, b) => {
  const y = 0.29275 * r + 0.70725 * g;
  return [y, y, Math.max(0, -0.02234 * r + 0.02234 * g + b)];
};
function wirkung(c, blind) {
  const r = linear(c[0]), g = linear(c[1]), b = linear(c[2]);
  return blind ? [lab(r, g, b), lab(...ROTBLIND(r, g, b)), lab(...GRUENBLIND(r, g, b))] : [lab(r, g, b)];
}
var abstandVon = (a, b) => {
  let m = Infinity;
  for (let i2 = 0; i2 < a.length; i2++) m = Math.min(m, Math.hypot(a[i2][0] - b[i2][0], a[i2][1] - b[i2][1], a[i2][2] - b[i2][2]));
  return m;
};
var farbAbstand = (a, b, blind = false) => 100 * abstandVon(wirkung(a, blind), wirkung(b, blind));
function ausLch(L, C, h) {
  const a = C * Math.cos(h), b = C * Math.sin(h);
  const l = (L + 0.3963377774 * a + 0.2158037573 * b) ** 3, m = (L - 0.1055613458 * a - 0.0638541728 * b) ** 3, s = (L - 0.0894841775 * a - 1.291485548 * b) ** 3;
  const v = [4.0767416621 * l - 3.3077115913 * m + 0.2309699292 * s, -1.2684380046 * l + 2.6097574011 * m - 0.3413193965 * s, -0.0041960863 * l - 0.7034186147 * m + 1.707614701 * s];
  return v.some((x2) => x2 < -2e-3 || x2 > 1.002) ? null : v.map((x2) => Math.round(Math.max(0, Math.min(255, gamma(Math.max(0, x2))))));
}
var VORRAT = [];
for (const L of [0.38, 0.47, 0.56, 0.66, 0.76]) for (const C of [0.08, 0.13, 0.17]) for (let k = 0; k < 24; k++) {
  const c = ausLch(L, C, k / 24 * Math.PI * 2);
  if (c) VORRAT.push(c);
}
var UMGEBUNG = [[74, 122, 140], [150, 150, 95], [152, 152, 152]];
function verteileFarben(mensch, orte2, blind = false, dX2 = (d) => d) {
  const vorrat = VORRAT.map((c) => ({ c, w: wirkung(c, blind) })), ich = (typeof mensch[0] === "number" ? [mensch] : mensch).map((c) => wirkung(c, blind)), um = UMGEBUNG.map((c) => wirkung(c, blind));
  const grund2 = vorrat.map((v) => Math.min(...ich.map((w) => abstandVon(v.w, w) * 0.65), ...um.map((u) => abstandVon(v.w, u) * 1.6)));
  const weite = Math.max(1, ...orte2.map((o) => Math.hypot(dX2(o.x - orte2[0].x), o.y - orte2[0].y))) / 3, wahl2 = [];
  for (const [k, o] of orte2.entries()) {
    let best = 0, wert = -1;
    for (let i2 = 0; i2 < vorrat.length; i2++) {
      let d = grund2[i2];
      for (let j = 0; j < k && d > wert; j++) d = Math.min(d, abstandVon(vorrat[i2].w, vorrat[wahl2[j]].w) * Math.min(1.7, 0.75 + Math.hypot(dX2(o.x - orte2[j].x), o.y - orte2[j].y) / weite));
      if (d > wert) {
        wert = d;
        best = i2;
      }
    }
    wahl2.push(best);
  }
  return wahl2.map((i2) => vorrat[i2].c);
}
var EIGEN = 0.11;
var naechste = (w, vergeben) => Math.min(Infinity, ...vergeben.map((v) => abstandVon(w, v)));
function vergibFarben(wuensche) {
  const vergeben = [], vorrat = VORRAT.map((c) => ({ c, w: wirkung(c, false) }));
  return wuensche.map((wunsch) => {
    let c = wunsch, w = wirkung(wunsch, false);
    if (naechste(w, vergeben) < EIGEN) {
      const frei = vorrat.filter((v) => naechste(v.w, vergeben) >= EIGEN), alt = w;
      const wahl2 = frei.length ? frei.reduce((a, b) => abstandVon(b.w, alt) < abstandVon(a.w, alt) ? b : a) : vorrat.reduce((a, b) => naechste(b.w, vergeben) > naechste(a.w, vergeben) ? b : a);
      c = wahl2.c;
      w = wahl2.w;
    }
    vergeben.push(w);
    return c;
  });
}
function teamPalette(liste2) {
  const vorrat = VORRAT.map((c) => ({ c, w: wirkung(c, false) })), um = UMGEBUNG.map((c) => wirkung(c, false)), vergeben = [];
  return liste2.map((team) => {
    let best = vorrat[0], wert = -1;
    for (const v of vorrat) {
      if (team === 1 ? v.c[0] < v.c[2] + 40 || v.c[0] < v.c[1] + 15 : v.c[2] < v.c[0] + 10 && v.c[1] < v.c[0] + 60) continue;
      const d = Math.min(naechste(v.w, vergeben), ...um.map((u) => abstandVon(v.w, u) * 1.6));
      if (d > wert) {
        wert = d;
        best = v;
      }
    }
    vergeben.push(best.w);
    return best.c;
  });
}
function zufallsFarbe(zufall) {
  for (let t = 0; t < 40; t++) {
    const c = ausLch(0.4 + zufall() * 0.32, 0.12 + zufall() * 0.1, zufall() * Math.PI * 2);
    if (c && UMGEBUNG.every((u) => farbAbstand(c, u) > 10)) return c;
  }
  return [178, 34, 34];
}

// src/game/sim/teams.ts
var teams_exports = {};
__export(teams_exports, {
  checkTeams: () => checkTeams,
  hasWon: () => hasWon,
  partnerOf: () => partnerOf,
  sameTeam: () => sameTeam,
  setupTeams: () => setupTeams,
  teamAhead: () => teamAhead,
  teamLand: () => teamLand,
  teamOrte: () => teamOrte,
  teamSites: () => teamSites
});
var WARM = [[178, 34, 34], [222, 140, 30]];
var KALT = [[31, 78, 145], [20, 140, 130]];
function teamFarben(ich, blind = false) {
  if (!ich) return [...WARM, ...KALT];
  const naehe = (l) => Math.min(...l.map((c) => farbAbstand(ich, c, blind))), [mit, gegen] = naehe(WARM) <= naehe(KALT) ? [WARM, KALT] : [KALT, WARM];
  return [ich, mit.reduce((a, b) => farbAbstand(ich, b, blind) > farbAbstand(ich, a, blind) ? b : a), ...gegen];
}
function teamSites(sites) {
  if (sites.length < TEAM_REALMS) return sites;
  const gap = 70 * this.scale;
  const far = (a, b) => hypot(this.dX(a.x - b.x), a.y - b.y);
  const mate = (a, list) => list.slice().sort((p, q) => (far(a, p) < gap ? 1e6 : 0) + far(a, p) - (far(a, q) < gap ? 1e6 : 0) - far(a, q))[0];
  const own = sites[0], rest = sites.slice(1);
  const ownMate = mate(own, rest);
  const others = rest.filter((s) => s !== ownMate).sort((p, q) => Math.min(far(own, p), far(ownMate, p)) - Math.min(far(own, q), far(ownMate, q)));
  const foe = others[Math.floor(others.length / 2)], foeMate = mate(foe, others.filter((s) => s !== foe));
  const first = [own, ownMate, foe, foeMate];
  if (this.human) first.splice(1, 1);
  return [...first, ...sites.filter((s) => !first.includes(s))];
}
function teamOrte(sites) {
  const bots = this.options.teamListe.slice(this.players.length - 1);
  const weit = (a, b) => hypot(a.x - b.x, a.y - b.y), eins = sites[0];
  const nachWeite = sites.slice(1).sort((p, q) => weit(eins, p) - weit(eins, q)), zwei = nachWeite[Math.floor(nachWeite.length * 0.6)] ?? eins;
  const frei = sites.slice(), wahl2 = [];
  for (const team of bots) {
    if (!frei.length) break;
    const mitte = team === 1 ? eins : zwei;
    let best = 0;
    for (let i2 = 1; i2 < frei.length; i2++) if (weit(mitte, frei[i2]) < weit(mitte, frei[best])) best = i2;
    wahl2.push(...frei.splice(best, 1));
  }
  return [...wahl2, ...frei];
}
function setupTeams() {
  const liste2 = this.options.teamListe, farben = liste2 ? teamPalette(liste2) : teamFarben(this.options.farbe, this.options.farbenblind);
  for (const p of this.players) {
    if (!p.id || p.id > (liste2 ? liste2.length : TEAM_REALMS)) continue;
    p.team = liste2 ? liste2[p.id - 1] : p.id <= 2 ? 1 : 2;
    p.color = farben[p.id - 1].slice();
  }
  for (const p of this.players) for (const q of this.players) if (this.sameTeam(p.id, q.id)) p.allies.set(q.id, Number.MAX_SAFE_INTEGER);
}
function sameTeam(a, b) {
  const t = this.players[a]?.team;
  return a !== b && !!t && t === this.players[b]?.team;
}
function partnerOf(pid) {
  const mit = this.players.filter((p) => this.sameTeam(pid, p.id));
  return (mit.find((p) => p.alive) ?? mit[0])?.id ?? 0;
}
function teamLand(team) {
  let n = 0;
  for (const p of this.players) if (p.team === team && p.alive) n += p.territory;
  return n;
}
function teamAhead(team) {
  let own = 0, foes = 0;
  for (const p of this.players) if (p.team && p.alive) {
    if (p.team === team) own += this.maxTroops(p);
    else foes += this.maxTroops(p);
  }
  const land = this.teamLand(team);
  return land >= this.totalLand * 0.4 && land >= this.teamLand(3 - team) * 4 && own > foes;
}
function hasWon(pid) {
  return !!pid && this.phase === "over" && (this.winner === pid || this.sameTeam(pid, this.winner));
}
function checkTeams() {
  for (const team of [1, 2]) {
    const own = this.players.filter((p) => p.team === team && p.alive);
    if (!own.length) continue;
    const foes = this.players.some((p) => p.team && p.team !== team && p.alive);
    const share = !this.endless && !this.rules.conquest && this.teamLand(team) >= this.totalLand * this.options.victoryShare;
    if (foes && !share) continue;
    const best = own.find((p) => p.id === this.human) ?? own.reduce((m, p) => p.territory > m.territory ? p : m);
    this.declareWinner(best.id);
    return;
  }
}

// src/game/sim/game.ts
var szenarioMethods = { setzeSzenario };
var PALETTE = [
  [178, 34, 34],
  [31, 78, 145],
  [46, 125, 50],
  [214, 140, 22],
  [111, 55, 140],
  [0, 128, 128],
  [190, 85, 40],
  [120, 130, 30],
  [200, 60, 120],
  [60, 110, 180],
  [150, 40, 60],
  [30, 150, 110],
  [230, 110, 60],
  [90, 70, 160],
  [160, 120, 40],
  [40, 160, 190],
  [170, 60, 170],
  [100, 150, 40],
  [210, 80, 80],
  [20, 100, 70],
  [180, 140, 200],
  [120, 80, 50],
  [70, 140, 210],
  [220, 180, 40],
  [140, 20, 90],
  [50, 60, 120],
  [200, 120, 30],
  [110, 180, 150],
  [160, 50, 30],
  [80, 120, 60],
  [230, 130, 150],
  [60, 80, 170]
];
for (let k = 0; PALETTE.length < 72; k++) {
  const h = (k * 137.508 + 20) % 360, l = [0.42, 0.55, 0.34][k % 3], sat = [0.62, 0.5, 0.7][(k >> 1) % 3];
  const f = (n) => {
    const q = (n + h / 30) % 12, a = sat * Math.min(l, 1 - l);
    return Math.round(255 * (l - a * Math.max(-1, Math.min(q - 3, 9 - q, 1))));
  };
  PALETTE.push([f(0), f(8), f(4)]);
}
function luecke(q, t, W) {
  const da = new Uint8Array(W);
  for (let m = 0; m < t; m++) da[q[m] % W] = 1;
  if (!da[0] || !da[W - 1]) return 0;
  let best = 0, ende = 0;
  for (let x2 = 0, leer = 0; x2 < W; x2++) {
    leer = da[x2] ? 0 : leer + 1;
    if (leer > best) {
      best = leer;
      ende = x2 + 1;
    }
  }
  return best ? ende : 0;
}
var Game = class _Game {
  constructor(options2) {
    /** Nach eigenem Sieg weiterspielen */
    this.endless = false;
    /** Der Mensch hatte das Siegziel schon erreicht und kämpft freiwillig weiter: Er darf jederzeit als Sieger aufhören */
    this.won = false;
    this.towers = [];
    this.flags = [];
    /** Felder rund um jeden Turm, die alle einem Reich gehören müssen */
    this.towerRings = [];
    /** Bombentrichter, nur auf Karten mit echten Höhen (reine Ansicht, keine Wirkung im Spiel) */
    this.craters = [];
    this.boatStampId = 0;
    /** Seewege werden über mehrere Schritte gesucht, damit lange Routen nicht ruckeln */
    this.plans = [];
    this.players = [];
    this.buildings = /* @__PURE__ */ new Map();
    this.attacks = [];
    this.boats = [];
    this.missiles = [];
    this.planes = [];
    /** gestartete Schiffe/Flieger aller Bots (für das Verhältnis etwa 10 : 1) */
    this.botBoats = 0;
    this.botPlanes = 0;
    /** höchste Gipfel (Flieger weichen aus), erst bei Bedarf berechnet */
    this.peaks = null;
    this.ships = [];
    /** Schüsse der Kriegsschiffe (nur Anzeige): von/zu Feld, sichtbar bis Schritt */
    this.shots = [];
    /** Zuletzt gebaute Gebäude (für Vergeltungsschläge der Bots) */
    this.recentBuilds = [];
    this.offers = [];
    this.tick = 0;
    this.phase = "spawn";
    this.spawnTicks = 0;
    this.winner = 0;
    this.human = 0;
    /** Nach Spielende weiter zuschauen */
    this.spectate = false;
    /** Der Sieger steht endgültig fest – Zuschauen lohnt nicht mehr */
    this.decided = false;
    /** Geänderte Felder seit dem letzten Abholen (für die Darstellung) */
    this.dirty = [];
    this.events = [];
    this.gapQueue = null;
    /** Zählt jede Besitzänderung (für die Darstellung, damit Namen und Zoom nicht veralten) */
    this.ownerVersion = 0;
    this.partsAt = -Infinity;
    this.partsVer = -1;
    this.parts = [];
    this.partsResult = [];
    this.partsJob = null;
    this.partsJobVer = -1;
    this.partsAll = null;
    this.partQueue = new Int32Array(0);
    this.underAttack = new Uint8Array(64);
    this.stampId = 1;
    /** Wiederverwendete Puffer für advanceAttack() – spart eine Zuteilung pro Angriff und Takt (viele Bots, viele Angriffe) */
    this.attackCand = [];
    this.attackWeight = [];
    this.nextAttackId = 1;
    this.nextBoatId = 1;
    this.nextMissileId = 1;
    this.nextPlaneId = 1;
    this.nextShipId = 1;
    // Grobes Seegitter für Handels- und Kriegsschiffe
    this.seaMask = null;
    this.seaComp = null;
    this.seaCompSize = [];
    this.portSea = /* @__PURE__ */ new Map();
    this.routes = /* @__PURE__ */ new Map();
    this.routeJobs = [];
    /** Gitter der Kurswahl (course.ts), erst bei Bedarf berechnet */
    this.gridShip = null;
    this.gridBoat = null;
    this.options = options2;
    this.rules = this.gentle ? { ...STANDARD } : fullRules(options2.rules);
    this.rng = mulberry32(options2.seed);
    const id = options2.map && MAPS.has(options2.map + ":1") ? options2.map : "europe";
    this.scale = MAPS.has(id + ":" + (options2.scale ?? 1)) ? options2.scale ?? 1 : 1;
    this.cellArea = this.scale * this.scale;
    const map = MAPS.get(id + ":" + this.scale);
    this.W = map.MAP_W;
    this.H = map.MAP_H;
    this.N = this.W * this.H;
    this.rund = !!map.MAP_RUND;
    this.terrain = loadTerrain(id + ":" + this.scale, !!options2.relief);
    this.arena = map.arena ?? null;
    const umriss = options2.relief ? map.MAP_VOID_RELIEF : map.MAP_VOID;
    this.voidMask = umriss && !this.rund ? unpack(umriss) : null;
    this.owner = new Uint16Array(this.N);
    this.scorched = new Uint8Array(this.N);
    this.coastal = new Uint8Array(this.N);
    this.shore = new Uint8Array(this.N);
    this.stamp = new Int32Array(this.N);
    this.boatPrev = new Int32Array(this.N);
    let land = 0;
    for (let i2 = 0; i2 < this.N; i2++) {
      if (this.terrain[i2] === T_WATER) continue;
      if (!(this.terrain[i2] & RIVER_BIT)) land++;
      for (const j of this.neighbors4(i2)) if (j >= 0 && this.terrain[j] === T_WATER && !this.isVoid(j)) {
        this.coastal[i2] = 1;
        break;
      }
      if (!(this.terrain[i2] & RIVER_BIT)) {
        for (const j of this.neighbors4(i2)) if (j >= 0 && this.isNav(j)) {
          this.shore[i2] = 1;
          break;
        }
      }
    }
    this.totalLand = land;
    this.sea();
    if (options2.bots || options2.mp) {
      this.shipGrid();
      this.boatGrid();
    }
    this.landmass = new Int32Array(this.N).fill(-1);
    let massId = 0;
    for (let s = 0; s < this.N; s++) {
      if (this.terrain[s] === T_WATER || this.landmass[s] >= 0) continue;
      const q = [s];
      this.landmass[s] = massId;
      for (let h = 0; h < q.length; h++) {
        for (const j of this.neighbors4(q[h])) if (j >= 0 && this.terrain[j] !== T_WATER && this.landmass[j] < 0) {
          this.landmass[j] = massId;
          q.push(j);
        }
      }
      massId++;
    }
    this.waterBody = new Int32Array(this.N).fill(-1);
    let bodyId = 0;
    for (let s = 0; s < this.N; s++) {
      if (!this.isNav(s) || this.waterBody[s] >= 0) continue;
      const q = [s];
      this.waterBody[s] = bodyId;
      for (let h = 0; h < q.length; h++) {
        for (const j of this.neighbors4(q[h])) if (j >= 0 && this.isNav(j) && this.waterBody[j] < 0) {
          this.waterBody[j] = bodyId;
          q.push(j);
        }
      }
      bodyId++;
    }
    this.boatQueue = new Int32Array(this.N);
    this.boatStamp = new Int32Array(this.N);
    this.landQueue = new Int32Array(3e4 * this.scale + 8);
    this.players.push(this.makePlayer(0, "Neutral", [0, 0, 0], true, 0));
    let sites = map.MAP_SITES.slice();
    const sz = options2.szenario;
    if (sz) this.setzeSzenario(sz, options2.humans?.length ? options2.plaetze ?? [] : options2.humanName === null ? [] : [options2.du ?? sz.du], options2.humans);
    for (let i2 = id === "lernen" ? 0 : sites.length - 1; i2 > 0; i2--) {
      const j = Math.floor(this.rng() * (i2 + 1));
      [sites[i2], sites[j]] = [sites[j], sites[i2]];
    }
    const colors = PALETTE.slice();
    if (options2.humans?.length && !sz) {
      for (const [k, name] of options2.humans.entries()) this.players.push(this.makePlayer(this.players.length, name.slice(0, 16), options2.farben?.[k] ?? colors[k % colors.length], false, 0));
      colors.splice(0, Math.min(colors.length - 1, options2.humans.length));
    } else if (options2.humanName !== null && !sz) {
      const p = this.makePlayer(1, options2.humanName || "Du", options2.farbe ?? colors[0], false, 0);
      colors.shift();
      this.players.push(p);
      this.human = 1;
    }
    if (this.teams) sites = options2.teamListe ? this.teamOrte(sites) : this.teamSites(sites);
    const botCount = sz ? 0 : options2.teamListe ? options2.teamListe.length - (this.players.length - 1) : this.teams ? TEAM_REALMS - (this.players.length - 1) : id === "lernen" ? Math.min(options2.bots, 2) : this.arena ? Math.max(0, Math.min(options2.bots, 2 - (this.players.length - 1))) : options2.bots;
    const lern = id === "lernen" && this.human === 1;
    if (options2.farbe) colors.splice(0, colors.length, ...verteileFarben(options2.farbe, sites.slice(lern ? 1 : 0, (lern ? 1 : 0) + Math.max(1, botCount)), options2.farbenblind, (d) => this.dX(d)));
    else if (options2.farben) colors.splice(0, colors.length, ...verteileFarben(options2.farben, sites.slice(0, Math.max(1, botCount)), false, (d) => this.dX(d)));
    for (let k = 0; k < botCount && k + (lern ? 1 : 0) < sites.length; k++) {
      const s = sites[k + (lern ? 1 : 0)];
      const p = this.makePlayer(this.players.length, s.name, colors[k % colors.length], true, options2.botSkill);
      this.players.push(p);
      if (this.arena) continue;
      const k2 = 30 * this.scale;
      const cell = this.findSpawnCell(s.x + Math.round((this.rng() - 0.5) * k2), s.y + Math.round((this.rng() - 0.5) * k2));
      if (cell >= 0) this.spawn(p.id, cell);
      else if (this.teams) this.autoSpawn(p.id);
    }
    const SYL1 = ["Ar", "Bel", "Cor", "Dun", "El", "Fen", "Gar", "Hal", "Is", "Jor", "Kel", "Lun", "Mor", "Nor", "Os", "Pel", "Rin", "Sul", "Tor", "Ul", "Var", "Wen", "Zar", "Bra", "Dor", "Kar"];
    const SYL2 = ["a", "en", "or", "ik", "un", "ar", "is", "ot", "ia", "em", "ul", "as"];
    const used = new Set(this.players.map((p) => p.name));
    for (let k = 0; k < (this.arena || this.teams ? 0 : options2.tribes ?? 0); k++) {
      let name = "";
      for (let t = 0; t < 20 && (!name || used.has(name)); t++) name = SYL1[Math.floor(this.rng() * SYL1.length)] + SYL2[Math.floor(this.rng() * SYL2.length)];
      used.add(name);
      const v = 128 + Math.floor(this.rng() * 50), tint = Math.floor(this.rng() * 14) - 7;
      const p = this.makePlayer(this.players.length, name, [v + tint, v, v - tint], true, 3);
      this.players.push(p);
      for (let t = 0; t < 60; t++) {
        const near2 = id === "grenzland" && !t ? GRENZ_NAH[k] : void 0;
        const i2 = near2 ? near2[1] * this.W + near2[0] : Math.floor(this.rng() * this.N);
        if (!this.isLand(i2) || this.isRiver(i2) || this.owner[i2] !== 0) continue;
        if (id === "grenzland" && !near2 && Math.abs(i2 % this.W - GRENZ_START.x) < 60 && Math.abs(Math.floor(i2 / this.W) - GRENZ_START.y) < 60) continue;
        const cell = this.findSpawnCell(i2 % this.W, Math.floor(i2 / this.W));
        if (cell >= 0) {
          this.spawn(p.id, cell);
          break;
        }
      }
      if (!p.spawned) p.alive = false;
    }
    if (lern) {
      const c = this.findSpawnCell(sites[0].x, sites[0].y);
      if (c >= 0 && this.spawn(1, c)) {
        this.players[1].troops = 12e3;
        this.players[1].gold = 3e4;
        for (const p of this.players) if (p.isBot) {
          p.troops = 2500;
          p.nextThink = 600 + Math.floor(this.rng() * 100);
        }
      }
      this.phase = "play";
    }
    if (!this.human && !options2.humans?.length) this.phase = "play";
    if (this.arena) this.setupArena(map.MAP_SITES);
    if (this.teams) this.setupTeams();
    if (options2.mp) this.underAttack = new Uint8Array(this.players.length);
  }
  /** Kurzpartie auf der Lernkarte: nur Angriff, Boote und Hafen, alles andere gesperrt */
  get lern() {
    return this.options.map === "lernen";
  }
  /** Übungsinsel und begleitete Partie: Die Bots sind zum Menschen friedlicher */
  get gentle() {
    return this.options.map === "lernen" || this.options.map === "grenzland";
  }
  /** bis zu diesem Schritt greifen die Bots den Menschen dort nicht von sich aus an (Gegenwehr immer) */
  get peaceUntil() {
    return this.lern ? 900 : this.gentle ? 600 : this.rules.peace * TICKS_PER_SECOND;
  }
  /** Preise: in der Arena die Hälfte, dazu die Sonderregel */
  get priceFactor() {
    return (this.arena ? ARENA_PRICE : 1) * this.rules.prices;
  }
  /** Teams? 2 gegen 2 im Einzelspieler, beliebig große im Mehrspieler; nicht in Arena, Übungsinsel und begleiteter Partie */
  get teams() {
    return (this.options.mp ? !!this.options.teamListe : !!this.options.teams) && !this.arena && !this.gentle;
  }
  /** Wird mit Sonderregeln, in Teams oder mit einem eigenen Szenario gespielt? (zählt nicht für Rangliste und Erfolge) */
  get custom() {
    return this.teams || !!this.options.szenario || Object.keys(ruleChanges(this.rules)).length > 0;
  }
  /** Mehrspieler: Spieler ohne Startplatz an einem zufälligen freien Ort beginnen lassen */
  autoSpawn(pid) {
    const p = this.players[pid];
    if (!p || p.spawned) return;
    for (let t = 0; t < 400; t++) {
      const i2 = Math.floor(this.rng() * this.N);
      if (!this.isLand(i2) || this.isRiver(i2) || this.owner[i2] !== 0) continue;
      const cell = this.findSpawnCell(i2 % this.W, Math.floor(i2 / this.W));
      if (cell >= 0 && this.spawn(pid, cell)) return;
    }
  }
  /** Mehrspieler: Anteil für Angriffe (wird als Befehl übertragen) */
  setAttackRatio(pid, r) {
    const p = this.players[pid];
    if (p) p.attackRatio = Math.min(1, Math.max(0.05, Number(r) || 0.3));
  }
  /** Mehrspieler: Der Server beendet die Partie, z. B. nach dem Aufgeben im Zweikampf */
  entscheide(pid) {
    if (this.phase === "play" && this.players[pid]?.alive) this.declareWinner(pid);
  }
  /** Mehrspieler: Reich eines Spielers, der gegangen ist, übernimmt ein Bot (und zurück) */
  setControlled(pid, bot, skill) {
    const p = this.players[pid];
    if (!p || !pid) return;
    p.isBot = bot;
    if (bot) {
      p.skill = skill;
      p.nextThink = this.tick + 1;
    }
  }
  makePlayer(id, name, color, isBot, skill) {
    return {
      id,
      name,
      color,
      isBot,
      alive: id !== 0,
      spawned: false,
      troops: 0,
      gold: 0,
      territory: 0,
      landValue: 0,
      sumX: 0,
      sumY: 0,
      attackRatio: 0.3,
      border: /* @__PURE__ */ new Set(),
      skill,
      counts: Object.fromEntries(BUILDINGS.map((b) => [b.type, 0])),
      allies: /* @__PURE__ */ new Map(),
      traitorUntil: 0,
      infamyUntil: 0,
      lastFight: /* @__PURE__ */ new Map(),
      warTarget: 0,
      warUntil: 0,
      nextOffer: 0,
      nextBomb: 0,
      nextIsland: 0,
      nextHelp: 0,
      nextThink: Math.floor(this.rng() * 20),
      conquered: 0,
      lost: 0,
      coastCells: 0,
      seaCoast: /* @__PURE__ */ new Map(),
      eliminatedAt: 0
    };
  }
  *partsGen() {
    const N = this.N, W = this.W, H = this.H, own = this.owner, np = this.players.length, stamp = this.stamp, rund = this.rund;
    const cnt = new Uint32Array(np);
    for (let i2 = 0; i2 < N; i2++) {
      const o = own[i2];
      if (o) cnt[o]++;
      if ((i2 & 1048575) === 1048575) yield;
    }
    const start = new Uint32Array(np + 1);
    for (let p = 0; p < np; p++) start[p + 1] = start[p] + cnt[p];
    if (!this.partsAll || this.partsAll.length < start[np]) this.partsAll = new Int32Array(start[np]);
    const all = this.partsAll;
    const fill = Uint32Array.from(start);
    for (let i2 = 0; i2 < N; i2++) {
      const o = own[i2];
      if (o) all[fill[o]++] = i2;
      if ((i2 & 1048575) === 1048575) yield;
    }
    if (this.partQueue.length < start[np] + 16) this.partQueue = new Int32Array(start[np] + 16);
    const q = this.partQueue, cap = q.length, sid = ++this.stampId;
    const parts = new Array(np).fill(null);
    let work = 0;
    for (let p = 1; p < np; p++) {
      let best = null;
      for (let k = start[p]; k < start[p + 1]; k++) {
        const seed = all[k];
        if (own[seed] !== p || stamp[seed] === sid || this.terrain[seed] & RIVER_BIT) continue;
        stamp[seed] = sid;
        let h = 0, t = 0;
        q[t++] = seed;
        while (h < t) {
          const c = q[h++], x2 = c % W;
          const l = x2 > 0 ? c - 1 : rund ? c + W - 1 : -1, r = x2 < W - 1 ? c + 1 : rund ? c - W + 1 : -1;
          if (l >= 0 && this.landOf(l, p, sid)) {
            stamp[l] = sid;
            q[t++] = l;
          }
          if (r >= 0 && this.landOf(r, p, sid)) {
            stamp[r] = sid;
            q[t++] = r;
          }
          if (c >= W && this.landOf(c - W, p, sid)) {
            stamp[c - W] = sid;
            q[t++] = c - W;
          }
          if (c < N - W && this.landOf(c + W, p, sid)) {
            stamp[c + W] = sid;
            q[t++] = c + W;
          }
        }
        work += t;
        if (!best || t > best.area) {
          let sx = 0, sy = 0, x0 = W, y0 = H, x1 = -1, y1 = -1;
          const ab = rund ? luecke(q, t, W) : 0;
          for (let m = 0; m < t; m++) {
            const c = q[m], x2 = c % W + (c % W < ab ? W : 0), y = c / W | 0;
            sx += x2;
            sy += y;
            if (x2 < x0) x0 = x2;
            if (x2 > x1) x1 = x2;
            if (y < y0) y0 = y;
            if (y > y1) y1 = y;
          }
          const mx = sx / t, my = sy / t;
          let near2 = q[0], bd = Infinity;
          for (let m = 0; m < t; m++) {
            const c = q[m], dx = c % W + (c % W < ab ? W : 0) - mx, dy = (c / W | 0) - my, d = dx * dx + dy * dy;
            if (d < bd) {
              bd = d;
              near2 = c;
            }
          }
          best = { cell: near2, area: t, x0, y0, x1, y1 };
        }
        if (work > 3e5) {
          work = 0;
          yield;
        }
      }
      parts[p] = best;
    }
    this.partsResult = parts;
  }
  /** Läuft die Welt gerade? Beim Zuschauen kämpfen und bauen die Bots weiter. */
  get running() {
    return this.phase === "play" || this.phase === "over" && this.spectate;
  }
  neighbors4(i2) {
    const x2 = i2 % this.W;
    return [x2 > 0 ? i2 - 1 : this.rund ? i2 + this.W - 1 : -1, x2 < this.W - 1 ? i2 + 1 : this.rund ? i2 - this.W + 1 : -1, i2 >= this.W ? i2 - this.W : -1, i2 < this.N - this.W ? i2 + this.W : -1];
  }
  isLand(i2) {
    return i2 >= 0 && this.terrain[i2] !== T_WATER;
  }
  /** Befahrbar für Schiffe: Wasser und Flüsse */
  isNav(i2) {
    return i2 >= 0 && (this.terrain[i2] === T_WATER && !this.isVoid(i2) || (this.terrain[i2] & RIVER_BIT) !== 0);
  }
  /** außerhalb der Landesgrenze (nur Länderkarten) */
  isVoid(i2) {
    return this.voidMask !== null && this.voidMask[i2] === 1;
  }
  isRiver(i2) {
    return i2 >= 0 && (this.terrain[i2] & RIVER_BIT) !== 0;
  }
  /** nächstes freies Feld für einen Startplatz. `mountains`: auch im Gebirge (der Spieler darf, Bots suchen Täler) */
  findSpawnCell(x2, y, mountains = false) {
    let best = -1, bd = 1e9;
    const R = 30 * this.scale;
    for (let dy = -R; dy <= R; dy++) for (let dx = -R; dx <= R; dx++) {
      const i2 = this.feld(x2 + dx, y + dy);
      if (i2 < 0) continue;
      const t = this.terrain[i2] & 7;
      if (t === T_WATER || t === T_MOUNTAIN && !mountains || this.owner[i2] !== 0 || this.isRiver(i2)) continue;
      const d = dx * dx + dy * dy;
      if (d < bd) {
        bd = d;
        best = i2;
      }
    }
    return best;
  }
  /** Startgebiet setzen. Gibt false zurück, wenn das Feld ungeeignet ist. */
  spawn(pid, cell) {
    const p = this.players[pid];
    if (!this.isLand(cell) || this.owner[cell] !== 0 && this.owner[cell] !== pid) return false;
    if ((this.arena || this.options.szenario) && p.spawned) return false;
    if (p.spawned) {
      for (let i2 = 0; i2 < this.N; i2++) if (this.owner[i2] === pid) this.setOwner(i2, 0);
    }
    const cx = cell % this.W, cy = cell / this.W | 0;
    const r = SPAWN_RADIUS * this.scale;
    for (let dy = -r; dy <= r; dy++) for (let dx = -r; dx <= r; dx++) {
      if (dx * dx + dy * dy > r * r) continue;
      const i2 = this.feld(cx + dx, cy + dy);
      if (i2 < 0) continue;
      if (this.isLand(i2) && !this.isRiver(i2) && this.owner[i2] === 0) this.setOwner(i2, pid);
    }
    p.spawned = true;
    p.troops = 5e3;
    p.gold = this.rules.startGold;
    return true;
  }
  terrainCost(i2) {
    const t = this.terrain[i2];
    if (!this.rules.terrain) return t & RIVER_BIT ? RIVER_COST : 1;
    return TERRAIN[t & 7].cost * (t & RIVER_BIT ? RIVER_COST : 1);
  }
  terrainSpeed(i2) {
    const t = this.terrain[i2];
    if (!this.rules.terrain) return (t & RIVER_BIT ? RIVER_SPEED : 1) * (this.scorched[i2] ? 0.8 : 1);
    return TERRAIN[t & 7].speed * (t & RIVER_BIT ? RIVER_SPEED : 1) * (this.scorched[i2] ? 0.8 : 1);
  }
  maxTroops(p) {
    if (p.cheated) return 1e8;
    return Math.round((3e3 + p.landValue * 12 + (p.lv?.city ?? p.counts.city) * 15e3) * this.botBonus(p));
  }
  goldPerSecond(p) {
    const c = p.counts, t = p.lv ? p.lv.taxHigh - p.lv.taxLow : 0;
    return (10 + p.landValue * 0.015 * (1 + 0.25 * c.market) + c.city * 25 + (c.market + 0.5 * t) * 60 + (p.roadGold ?? 0)) * this.botBonus(p) * this.rules.income;
  }
  /** Schwere Bots bekommen 120 % von dem, was ein Mensch bei gleicher Größe bekommt (Heer und Gold) */
  botBonus(p) {
    return p.isBot && p.skill === 2 ? 1.2 : 1;
  }
  /** Heer-Wachstum pro Sekunde */
  growthPerSecond(p) {
    const max2 = this.maxTroops(p);
    let g = (40 + p.troops * 0.03 + max2 * 4e-3) * Math.max(0, 1 - p.troops / max2);
    g *= 1 + 0.12 * (p.lv?.barracks ?? p.counts.barracks);
    if (p.lv) g *= (1 - (this.options.taxCap ? Math.min(TAX_CAP, 0.08 * p.lv.taxHigh) : 0.08 * p.lv.taxHigh)) * (1 + 0.05 * p.lv.taxLow);
    if (this.underAttack[p.id]) g *= 0.5;
    if (p.isBot && p.skill === 0) g *= this.options.map === "grenzland" ? 0.4 : 0.7;
    if (p.isBot && p.skill === 1 && p.mind) g *= this.options.mild ? 0.6 : 0.8;
    if (p.isBot && p.skill === 3) g *= 0.45;
    g *= this.botBonus(p) * this.rules.growth;
    return g;
  }
  setOwner(i2, pid) {
    const old = this.owner[i2];
    if (old === pid) return;
    this.ownerVersion++;
    const x2 = i2 % this.W, y = i2 / this.W | 0;
    const v = TERRAIN[this.terrain[i2] & 7].value / this.cellArea;
    if (old) {
      const o = this.players[old];
      o.territory--;
      o.landValue -= v;
      o.sumX -= x2;
      o.sumY -= y;
      o.lost++;
      if (this.rund) this.zaehleRund(o, x2, -1);
      o.border.delete(i2);
      if (this.shore[i2]) {
        o.coastCells--;
        this.countSeaCoast(o, i2, -1);
      }
    }
    this.owner[i2] = pid;
    if (pid) {
      const p = this.players[pid];
      p.territory++;
      p.landValue += v;
      p.sumX += x2;
      p.sumY += y;
      p.conquered++;
      if (this.rund) this.zaehleRund(p, x2, 1);
      if (this.shore[i2]) {
        p.coastCells++;
        this.countSeaCoast(p, i2, 1);
      }
    }
    const b = this.buildings.get(i2);
    if (b) {
      this.players[b.owner].counts[b.type]--;
      if (pid && BUILDING[b.type].capturable) {
        b.owner = pid;
        b.paid = 0;
        this.players[pid].counts[b.type]++;
      } else this.buildings.delete(i2);
    }
    this.updateBorder(i2);
    for (const j of this.neighbors4(i2)) if (j >= 0) this.updateBorder(j);
    this.dirty.push(i2);
  }
  updateBorder(i2) {
    const pid = this.owner[i2];
    if (!pid) return;
    const p = this.players[pid];
    let edge = false;
    for (const j of this.neighbors4(i2)) if (j >= 0 && this.terrain[j] !== T_WATER && this.owner[j] !== pid) {
      edge = true;
      break;
    }
    if (edge) p.border.add(i2);
    else p.border.delete(i2);
  }
  /** Grenzt Spieler a an Gebiet von b (b = 0: neutrales Land)? */
  borders(a, b) {
    for (const c of this.players[a].border) {
      for (const j of this.neighbors4(c)) if (j >= 0 && this.owner[j] === b && this.terrain[j] !== T_WATER && !(this.terrain[j] & RIVER_BIT)) return true;
    }
    return false;
  }
  /** Einen Simulationsschritt ausführen */
  step(think) {
    if (this.phase === "over" && !this.spectate) return;
    if (this.phase === "spawn") {
      this.spawnTicks++;
      return;
    }
    this.tick++;
    const dt = 1 / TICKS_PER_SECOND;
    this.underAttack.fill(0);
    for (const a of this.attacks) {
      if (!a.target) continue;
      this.underAttack[a.target] = 1;
      this.players[a.attacker].lastFight.set(a.target, this.tick);
      this.players[a.target].lastFight.set(a.attacker, this.tick);
    }
    for (const p of this.players) {
      if (!p.alive || !p.spawned) continue;
      const max2 = this.maxTroops(p);
      const growth = this.growthPerSecond(p);
      p.troops = Math.min(max2, p.troops + growth * dt);
      if (p.troops > max2) p.troops -= (p.troops - max2) * 0.1;
      p.gold += this.goldPerSecond(p) * dt;
    }
    for (const a of this.attacks) this.advanceAttack(a);
    this.attacks = this.attacks.filter((a) => a.troops >= 1);
    for (const b of this.boats) {
      b.pos += b.speed;
      if (b.pos >= b.path.length - 1) {
        const target = this.owner[b.landing];
        if (target === b.owner) this.players[b.owner].troops += b.troops;
        else {
          const cost = this.cellCost(b.landing, b.owner, target);
          if (b.troops > cost) {
            this.capture(b.landing, b.owner, target);
            this.launchAttack(b.owner, target, b.troops - cost, b.landing);
          }
        }
        b.pos = -1;
      }
    }
    this.stepTrade();
    this.stepRoads();
    this.stepShips();
    this.boats = this.boats.filter((b) => b.pos >= 0 && this.players[b.owner].alive);
    this.processPlans(3e4 * (1 + Math.min(6, Math.floor(this.plans.length / 8))));
    this.processCourses(12e3);
    for (const m of this.missiles) {
      m.t += m.step;
      if (!m.aa) {
        const to = Math.min(1, m.t), now = m.sx + (m.tx - m.sx) * to;
        const y1 = m.sy + (m.ty - m.sy) * to;
        const from = this.towerFires(m.owner, m.tx, m.ty, now, y1);
        if (from >= 0) {
          m.aa = { from, hit: this.tick + AA_TICKS };
          this.events.push({ kind: "towerFire", owner: m.owner, cell: Math.round(y1) * this.W + Math.round(now) });
        }
      }
      if (m.aa) {
        m.t = Math.min(1, m.t);
        if (this.tick >= m.aa.hit) {
          this.events.push({ kind: "towerStop", owner: m.owner, cell: Math.round(m.sy + (m.ty - m.sy) * m.t) * this.W + Math.round(m.sx + (m.tx - m.sx) * m.t), what: m.type });
          m.t = -1;
        }
        continue;
      }
      if (this.tryIntercept(m)) {
        m.t = -1;
        continue;
      }
      if (m.t >= 1) {
        this.impact(m);
        m.t = -1;
      }
    }
    this.missiles = this.missiles.filter((m) => m.t >= 0);
    this.stepPlanes();
    this.stepTowers();
    this.stepFlags();
    if (this.phase === "over" && this.arena) return;
    if (this.tick % 10 === 0) {
      for (const p of this.players) {
        for (const [q, until] of p.allies) {
          if (until <= this.tick && q > p.id) {
            p.allies.delete(q);
            this.players[q].allies.delete(p.id);
            this.events.push({ kind: "expired", a: p.id, b: q });
          }
        }
      }
      this.offers = this.offers.filter((o) => o.expires > this.tick && this.players[o.from].alive && this.players[o.to].alive);
    }
    if (think) {
      for (const p of this.players) if (p.isBot && p.alive && p.id && this.tick >= p.nextThink) think(this, p);
    }
    if (this.tick % 5 === 0) this.checkEnd();
    if (this.tick % 20 === 0) this.recountBuildings();
  }
  checkEnd() {
    for (const p of this.players) {
      if (!p.id || !p.alive || !p.spawned) continue;
      if (p.territory === 0) {
        p.alive = false;
        p.eliminatedAt = this.tick;
        p.troops = 0;
        this.attacks = this.attacks.filter((a) => a.attacker !== p.id);
        this.boats = this.boats.filter((b) => b.owner !== p.id);
        for (const [cell, b] of this.buildings) if (b.owner === p.id) this.buildings.delete(cell);
        for (const q of p.allies.keys()) this.players[q].allies.delete(p.id);
        p.allies.clear();
        this.events.push({ kind: "eliminated", player: p.id, by: 0 });
        if (this.options.mp && !p.isBot && this.phase === "play") this.events.push({ kind: "defeat", player: p.id });
        else if (!this.options.mp && p.id === this.human && this.phase === "play") {
          this.phase = "over";
          this.events.push({ kind: "defeat", player: p.id });
          return;
        }
      }
    }
    const watching = this.phase === "over" && this.spectate;
    if (this.phase !== "play" && !watching) return;
    const alive = this.players.filter((p) => p.id && p.alive);
    const leader = alive.reduce((m, p) => p.territory > m.territory ? p : m, alive[0]);
    if (!leader) return;
    if (this.teams) {
      this.checkTeams();
      return;
    }
    if (alive.length === 2 && this.isAllied(alive[0].id, alive[1].id)) {
      alive[0].allies.delete(alive[1].id);
      alive[1].allies.delete(alive[0].id);
      this.events.push({ kind: "expired", a: alive[0].id, b: alive[1].id });
    }
    if (!this.rules.allianceTime && alive.length > 2 && alive.every((p) => p.allies.size >= alive.length - 1)) {
      for (const p of alive) for (const q of [...p.allies.keys()]) if (q > p.id) {
        p.allies.delete(q);
        this.players[q].allies.delete(p.id);
        this.events.push({ kind: "expired", a: p.id, b: q });
      }
    }
    if (alive.length === 1 || !this.arena && !this.endless && !this.rules.conquest && leader.territory >= this.totalLand * this.options.victoryShare) this.declareWinner(leader.id);
  }
  // ---------- Seegitter, Seewege, Handel, Kriegsschiffe ----------
  /** Breite und Höhe des groben Seegitters (= normale Karte) */
  get CW() {
    return Math.floor(this.W / this.scale);
  }
  get CH() {
    return Math.floor(this.H / this.scale);
  }
  /** Spielstand laden. Wirft einen Fehler, wenn der Text kein gültiger Spielstand ist. */
  static load(text2) {
    const d = JSON.parse(text2);
    if (!d || d.v !== 1) throw new Error("Unbekannter Spielstand");
    if (!MAPS.has((d.options.map ?? "europe") + ":" + (d.options.scale ?? 1))) throw new Error("Spielfeld nicht verf\xFCgbar");
    if (d.options.relief && !hasRelief(d.options.map, d.options.scale ?? 1)) throw new Error("H\xF6hen der Karte nicht verf\xFCgbar");
    const g = new _Game(d.options);
    const u = inflateSync(fromB64(d.owner));
    g.owner.set(new Uint16Array(u.buffer, u.byteOffset, u.byteLength >> 1));
    if (d.craters) for (const [cell, r, nuke, tick] of d.craters) g.craters.push({ cell, r, nuke: !!nuke, tick });
    if (d.scorched) g.scorched.set(inflateSync(fromB64(d.scorched)));
    const players = dec(d.players);
    for (const pl of players) for (const bd of BUILDINGS) pl.counts[bd.type] ??= 0;
    g.players.splice(0, g.players.length, ...players);
    g.buildings.clear();
    for (const b of dec(d.buildings)) {
      g.buildings.set(b.cell, b);
      if ((b.level ?? 1) > 1) {
        const pl = g.players[b.owner];
        (pl.upg ??= {})[b.type] = Math.max(pl.upg[b.type] ?? 1, b.level);
      }
      delete b.level;
    }
    g.recountBuildings();
    g.attacks = dec(d.attacks);
    g.boats = dec(d.boats);
    g.missiles = dec(d.missiles);
    g.ships = dec(d.ships);
    g.planes = d.planes ? dec(d.planes) : [];
    g.nextPlaneId = d.nextPlaneId ?? 1;
    g.botBoats = d.botBoats ?? 0;
    g.botPlanes = d.botPlanes ?? 0;
    g.offers = d.offers;
    g.recentBuilds = d.recentBuilds ?? [];
    if (d.towers) g.towers = d.towers;
    if (d.flags) g.flags = d.flags;
    g.plans = (d.plans ?? []).map((p) => ({ ...p, started: false, head: 0, tail: 0, id: 0 }));
    g.tick = d.tick;
    g.phase = d.phase;
    g.spawnTicks = d.spawnTicks;
    g.winner = d.winner;
    g.human = d.human;
    g.spectate = d.spectate;
    g.decided = d.decided;
    g.endless = d.endless;
    g.won = !!d.won;
    g.rng.setState(d.rng);
    [g.nextAttackId, g.nextBoatId, g.nextMissileId, g.nextShipId, g.stampId] = d.ids;
    g.ownerVersion++;
    g.dirty = [];
    g.events = [];
    return g;
  }
  /**
   * Alles vergessen, was nicht im Spielstand steht (gesuchte Seewege). Danach rechnet dieses Spiel genauso weiter wie eines,
   * das den Spielstand dieses Augenblicks lädt: So kann ein Spieler dazukommen, ohne dass die anderen neu laden.
   */
  abgleich() {
    this.routes.clear();
    this.routeJobs = [];
    this.plans = this.plans.map((p) => ({ pid: p.pid, landing: p.landing, body: p.body, troops: p.troops, started: false, head: 0, tail: 0, id: 0 }));
    this.recountBuildings();
  }
  /** Lohnt Zuschauen noch? (Partie vorbei, aber mehr als ein Reich lebt) */
  canWatch() {
    return this.phase === "over" && !this.decided && this.players.filter((p) => p.id && p.alive).length > 1;
  }
  /** Darf nach Spielende weitergekämpft werden? (eigener Sieg, oder ein anderer hat den Siegesanteil erreicht und man lebt noch) */
  canContinue() {
    const me = this.players[this.human];
    if (this.options.mp || this.arena) return false;
    return this.phase === "over" && !!this.human && !!me && me.alive && me.territory > 0 && this.players.some((p) => p.id && p.id !== this.human && p.alive && !this.sameTeam(p.id, this.human));
  }
  /** Nach Spielende weiterkämpfen, bis nur noch einer übrig ist (Siegesanteil zählt nicht mehr) */
  continueAfterVictory() {
    if (!this.canContinue()) return false;
    if (this.hasWon(this.human)) this.won = true;
    this.endless = true;
    this.spectate = false;
    this.decided = false;
    this.winner = 0;
    this.phase = "play";
    return true;
  }
  /** Kann niemand den Menschen noch einholen? Viermal so viel Land wie der Zweite und mehr Heer, als alle anderen zusammen aufstellen können */
  farAhead() {
    const me = this.players[this.human];
    if (this.options.mp || this.options.daily || this.arena || this.lern || this.endless || this.rules.conquest || !me?.alive) return false;
    if (this.teams) return this.teamAhead(me.team);
    if (me.territory < this.totalLand * 0.4) return false;
    let second = 0, troops = 0;
    for (const p of this.players) if (p.id && p.id !== me.id && p.alive) {
      second = Math.max(second, p.territory);
      troops += this.maxTroops(p);
    }
    return me.territory >= second * 4 && this.maxTroops(me) > troops;
  }
  /** Darf der Mensch die laufende Partie jetzt als Sieger beenden? */
  canClaim() {
    return this.phase === "play" && !!this.players[this.human]?.alive && !this.options.mp && (this.won || this.farAhead());
  }
  /** Partie als Sieger beenden. Weiterkämpfen bleibt danach möglich, solange noch jemand lebt. */
  claimVictory() {
    if (!this.canClaim()) return false;
    this.declareWinner(this.human);
    return true;
  }
  startPlay() {
    if (this.phase !== "spawn") return;
    this.phase = "play";
    const me = this.players[this.human];
    if (this.options.map === "grenzland" && me?.spawned) me.gold = Math.max(me.gold, 3e4);
  }
  takeDirty() {
    const d = this.dirty;
    this.dirty = [];
    return d;
  }
  takeEvents() {
    const e = this.events;
    this.events = [];
    return e;
  }
  incomingAttacks(pid) {
    let t = 0;
    for (const a of this.attacks) if (a.target === pid) t += a.troops;
    for (const b of this.boats) if (this.owner[b.landing] === pid) t += b.troops;
    return t;
  }
};
Object.assign(Game.prototype, arena_exports, parts_exports, attacks_exports, boats_exports, building_exports, diplomacy_exports, missiles_exports, sea_exports, course_exports, roads_exports, air_exports, warships_exports, save_exports, rund_exports, teams_exports, szenarioMethods);

// src/server/karten.ts
var bekannt = /* @__PURE__ */ new Set(["europe", ...ARENA_IDS]);
function ladeKarten() {
  const datei2 = [import_node_path3.default.join(PROGRAMM, "frangor-karten.json"), "frangor-karten.json"].find((f) => import_node_fs3.default.existsSync(f));
  if (!datei2) throw new Error("frangor-karten.json fehlt neben der Serverdatei");
  const alle2 = JSON.parse(import_node_fs3.default.readFileSync(datei2, "utf8"));
  for (const [rund, flach] of Object.entries(ZWILLING)) if (alle2[flach]?.MAP_DATA) {
    registerMap(1, { ...alle2[flach], MAP_RUND: true }, rund);
    bekannt.add(rund);
  }
  for (const [id, k] of Object.entries(alle2)) {
    if (k.MAP_DATA) registerMap(1, k, id);
    if (k.MAP_DATA_RELIEF) registerRelief(1, k, id);
    bekannt.add(id);
  }
  return bekannt.size;
}
var orte = (id) => bekannt.has(id) ? Math.max(2, mapSiteCount(id)) : 0;
var arena = (id) => isArena(id);

// src/server/partie.ts
var import_node_fs4 = __toESM(require("node:fs"));
var import_node_path4 = __toESM(require("node:path"));
var import_node_zlib = __toESM(require("node:zlib"));
var import_node_crypto = require("node:crypto");

// src/game/ai/mind.ts
var SEC = TICKS_PER_SECOND;
var MILD = { think: 64, react: [40, 102], blur: 0.3, need: 2.4, strike: 0.72, push: 0.52, grow: 0.62, ratio: 0.23, war: 34, guard: 1.4, guardWar: 1.5, thin: 0.3, build: 18, maxLevel: 2, idle: 0.07 };
var skillOf = (g, p) => p.skill === 1 && g.options.mild ? MILD : SKILL[p.skill] ?? SKILL[1];
var SKILL = [
  { think: 70, react: [45, 110], blur: 0.35, need: 2.35, strike: 0.75, push: 0.55, grow: 0.68, ratio: 0.2, war: 30, guard: 1.4, guardWar: 1.5, thin: 0.3, build: 22, maxLevel: 1, idle: 0.08 },
  // leicht
  { think: 46, react: [30, 85], blur: 0.25, need: 2.1, strike: 0.68, push: 0.48, grow: 0.55, ratio: 0.28, war: 40, guard: 1.4, guardWar: 1.5, thin: 0.3, build: 12, maxLevel: 3, idle: 0.05 },
  // normal
  { think: 14, react: [8, 24], blur: 0.08, need: 1.6, strike: 0.48, push: 0.3, grow: 0.3, ratio: 0.6, war: 70, guard: 1.4, guardWar: 1.5, thin: 0.3, build: 2.5, maxLevel: 5, idle: 0.01 },
  // schwer
  { think: 22, react: [20, 60], blur: 0.3, need: 1.4, strike: 0.5, push: 0.5, grow: 0.3, ratio: 0.3, war: 12, guard: 1.4, guardWar: 1.5, thin: 0.3, build: 99, maxLevel: 1, idle: 0 }
  // graue Stämme
];
var KINDS = [
  { name: "vorsichtig", agg: 0.25, care: 0.85, social: 0.65, loyal: 0.85, sea: 0.35, trade: 0.55, spite: 0.35 },
  { name: "angriffslustig", agg: 0.9, care: 0.2, social: 0.25, loyal: 0.45, sea: 0.4, trade: 0.25, spite: 0.75 },
  { name: "H\xE4ndler", agg: 0.35, care: 0.55, social: 0.85, loyal: 0.75, sea: 0.6, trade: 0.95, spite: 0.3 },
  { name: "Seefahrer", agg: 0.6, care: 0.4, social: 0.45, loyal: 0.6, sea: 0.95, trade: 0.65, spite: 0.45 },
  { name: "Opportunist", agg: 0.65, care: 0.45, social: 0.6, loyal: 0.1, sea: 0.45, trade: 0.45, spite: 0.2 }
];
function chance(a, b, c) {
  let h = Math.imul(a + 101, 374761393) ^ Math.imul(b + 7919, 668265263) ^ Math.imul((c | 0) + 31, 1274126177);
  h = Math.imul(h ^ h >>> 13, 1103515245);
  h = Math.imul(h ^ h >>> 16, 1597334677);
  return ((h ^ h >>> 15) >>> 0) / 4294967296;
}
function mindOf(g, p) {
  if (p.mind) return p.mind;
  const seed = g.options.seed | 0;
  const kind = Math.floor(chance(seed, p.id, 1) * KINDS.length);
  const k = KINDS[kind];
  const t = (v, n) => Math.max(0, Math.min(1, v + (chance(seed, p.id, n) - 0.5) * 0.3));
  return p.mind = {
    kind,
    agg: t(k.agg, 2),
    care: t(k.care, 3),
    social: t(k.social, 4),
    loyal: t(k.loyal, 5),
    sea: t(k.sea, 6),
    trade: t(k.trade, 7),
    spite: t(k.spite, 8),
    view: /* @__PURE__ */ new Map(),
    nb: /* @__PURE__ */ new Map(),
    nbAt: -1e3,
    seen: /* @__PURE__ */ new Map(),
    asked: /* @__PURE__ */ new Map(),
    goal: 0,
    goalAt: 0,
    warLand: 0,
    restUntil: 0,
    lastWar: g.tick,
    helpFor: 0,
    helpUntil: 0,
    dipAt: 0,
    buildAt: 0,
    seaAt: 0
  };
}
function feel(m, who, change) {
  m.view.set(who, Math.max(-100, Math.min(100, (m.view.get(who) ?? 0) + change)));
}

// src/game/ai/view.ts
var worlds = /* @__PURE__ */ new WeakMap();
function worldOf(g) {
  const old = worlds.get(g);
  if (old && old.tick === g.tick) return old;
  let top = 0, second = 0, leader = 0;
  for (const p of g.players) {
    if (!p.id || !p.alive) continue;
    if (p.territory > top) {
      second = top;
      top = p.territory;
      leader = p.id;
    } else if (p.territory > second) second = p.territory;
  }
  const share = top / Math.max(1, g.totalLand);
  const w = { tick: g.tick, thinks: 0, cells: 0, leader, brake: top > second * 1.25 && share > 0.18 ? Math.min(1, (share - 0.12) * 3) : 0, crowd: 0 };
  if (g.arena || g.gentle || g.teams) w.brake = 0;
  if (w.brake) {
    for (const p of g.players) if (p.alive && p.id !== leader && p.mind?.nb.has(leader) && !g.isAllied(p.id, leader)) w.crowd += p.troops;
    w.crowd /= g.players[leader].troops + 1e3;
  }
  worlds.set(g, w);
  return w;
}
var SAMPLES = 180;
var KEEP = 6;
var NB_AGE = 20;
function neighbours(g, p, m, w) {
  if (g.tick - m.nbAt < NB_AGE) return m.nb;
  const nb = /* @__PURE__ */ new Map(), W = g.W, N = g.N, own = g.owner, T = g.terrain;
  const step = Math.max(1, Math.floor(p.border.size / SAMPLES));
  let i2 = g.tick % step;
  for (const c of p.border) {
    if (i2++ % step) continue;
    const x2 = c % W;
    for (let d = 0; d < 4; d++) {
      const j = d === 0 ? x2 > 0 ? c - 1 : g.rund ? c + W - 1 : -1 : d === 1 ? x2 < W - 1 ? c + 1 : g.rund ? c - W + 1 : -1 : d === 2 ? c - W : c + W < N ? c + W : -1;
      if (j < 0 || T[j] === T_WATER || own[j] === p.id || g.isRiver(j)) continue;
      const e = nb.get(own[j]);
      if (!e) {
        nb.set(own[j], [step, j]);
        continue;
      }
      e[0] += step;
      if (e.length <= KEEP) e.push(j);
      else {
        const k = Math.floor(g.rng() * (e[0] / step));
        if (k < KEEP) e[k + 1] = j;
      }
    }
  }
  w.cells += p.border.size;
  m.nb = nb;
  m.nbAt = g.tick;
  return nb;
}
function guess(g, p, s, e) {
  return e.troops * (1 + (chance(p.id, e.id, Math.floor(g.tick / (30 * SEC))) * 2 - 1) * s.blur);
}
function power(g, p, s, e) {
  return (e.id === p.id ? e.troops : guess(g, p, s, e)) + g.growthPerSecond(e) * 12 + 200;
}
function attackers(g, pid) {
  const inc = /* @__PURE__ */ new Map();
  for (const a of g.attacks) if (a.target === pid && a.attacker) inc.set(a.attacker, (inc.get(a.attacker) ?? 0) + a.troops);
  for (const b of g.boats) if (g.owner[b.landing] === pid && b.owner !== pid) inc.set(b.owner, (inc.get(b.owner) ?? 0) + b.troops);
  return inc;
}
function threat(g, p, m, s, except) {
  let t = 0;
  for (const o of m.nb.keys()) {
    if (!o || o === except || g.isAllied(p.id, o)) continue;
    const e = g.players[o];
    if (!e.alive || e.skill === 3 && e.isBot) continue;
    let v = guess(g, p, s, e) * (g.atWar(p.id, o) ? 1 : 0.55);
    if ((m.view.get(o) ?? 0) > 25) v *= 0.6;
    if (busyWith(g, o, p.id)) v *= 0.6;
    if (v > t) t = v;
  }
  return t;
}
function busyWith(g, who, us) {
  for (const a of g.attacks) {
    if (a.attacker === who && a.target && a.target !== us) return true;
    if (a.target === who && a.attacker !== us) return true;
  }
  return false;
}
function marching(g, pid, target) {
  let t = 0;
  for (const a of g.attacks) if (a.attacker === pid && (target < 0 ? a.target !== 0 : a.target === target)) t += a.troops;
  return t;
}

// src/game/ai/places.ts
var cellAt = (g, x2, y) => g.feld(x2, y);
var dist2 = (g, a, b) => quad(g.dX(a % g.W - b % g.W)) + quad((a / g.W | 0) - (b / g.W | 0));
function riverBetween(g, a, b) {
  const x0 = a % g.W, y0 = a / g.W | 0, dx = g.dX(b % g.W - x0), dy = (b / g.W | 0) - y0;
  const n = Math.max(Math.abs(dx), Math.abs(dy));
  for (let k = 1; k <= n; k++) if (g.isRiver((y0 + Math.round(dy * k / n)) * g.W + g.wickel(x0 + Math.round(dx * k / n)))) return true;
  return false;
}
function frontCell(g, p, m, owner, sharp2, near2 = -1) {
  const e = m.nb.get(owner);
  let list = e ? e.slice(1).filter((c) => g.owner[c] === owner) : [];
  if (!list.length) {
    for (const c of p.border) {
      for (const j of g.neighbors4(c)) if (j >= 0 && g.owner[j] === owner && g.terrain[j] !== T_WATER && !g.isRiver(j)) {
        list = [j];
        break;
      }
      if (list.length) break;
    }
    if (!list.length) return -1;
  }
  const W = g.W, cx = g.mitteX(p), cy = p.sumY / p.territory, sc = g.scale;
  const goal = g.arena ? arenaGoal(g, p) : -1;
  const prizes = [], forts = [];
  if (owner && near2 < 0) {
    for (const b of g.buildings.values()) if (b.owner === owner) {
      if (b.type === "fort") forts.push(b.cell);
      else if (BUILDING[b.type].capturable) prizes.push(b.cell);
    }
  }
  const mids = owner && near2 < 0 && p.skill >= 1 ? roadMids(g, owner) : [];
  let best = -1, bv = -Infinity;
  for (const c of list) {
    const x0 = c % W, y0 = c / W | 0;
    let dx = g.dX(x0 - cx), dy = y0 - cy;
    if (goal >= 0) {
      dx = goal % W - x0;
      dy = (goal / W | 0) - y0;
    }
    const len = hypot(dx, dy) || 1;
    dx /= len;
    dy /= len;
    let v = g.rng() * (1.6 - sharp2), aim = c;
    if (near2 >= 0) v -= Math.sqrt(dist2(g, c, near2)) / (20 * sc);
    else {
      for (let d = 5; d <= 25; d += 5) {
        const j = cellAt(g, Math.round(x0 + dx * d * sc), Math.round(y0 + dy * d * sc));
        if (j < 0 || g.owner[j] !== owner || g.terrain[j] === T_WATER) {
          if (!owner) v -= 0.12;
          continue;
        }
        const t = TERRAIN[g.terrain[j] & 7];
        v += owner ? 0.1 * (1.6 - t.cost) : 0.2 * t.value;
      }
      if (goal >= 0) v += 3 - len / (40 * sc);
      if (prizes.length) {
        let d = Infinity;
        for (const b of prizes) d = Math.min(d, dist2(g, b, c));
        v += Math.max(0, 1 - Math.sqrt(d) / (70 * sc));
      }
      if (mids.length) {
        let d = Infinity;
        for (const b of mids) d = Math.min(d, dist2(g, b, c));
        v += 0.6 * Math.max(0, 1 - Math.sqrt(d) / (45 * sc));
      }
      for (const f of forts) if (dist2(g, f, c) < quad(32 * sc)) {
        v -= 0.8;
        break;
      }
    }
    if (v <= bv) continue;
    for (let d = 25 * sc; d >= 5 * sc; d -= 5 * sc) {
      const j = cellAt(g, Math.round(x0 + dx * d), Math.round(y0 + dy * d));
      if (j >= 0 && g.owner[j] === owner && g.terrain[j] !== T_WATER && !g.isRiver(j) && !riverBetween(g, c, j)) {
        aim = j;
        break;
      }
    }
    bv = v;
    best = aim;
  }
  return best;
}
function arenaGoal(g, p) {
  const cx = g.mitteX(p), cy = p.sumY / p.territory;
  const flag = g.flags.find((f) => f.player !== p.id)?.cell ?? -1;
  let best = flag, bd = flag >= 0 ? hypot(flag % g.W - cx, (flag / g.W | 0) - cy) * 0.6 : Infinity;
  for (const t of g.towers) {
    if (t.owner === p.id) continue;
    const c = t.y * g.W + Math.floor(g.W / 2), d = hypot(t.x - cx, t.y - cy);
    if (d < bd) {
      bd = d;
      best = c;
    }
  }
  return best;
}
function roadMids(g, owner) {
  if (!g.players[owner]?.roadGold) return [];
  const out = [];
  for (const r of g.roadNet()) if (!r.cut && g.buildings.get(r.a).owner === owner && g.buildings.get(r.b).owner === owner) out.push(Math.floor((Math.floor(r.a / g.W) + Math.floor(r.b / g.W)) / 2) * g.W + (g.rund ? g.wickel(Math.floor(r.a % g.W + g.dX(r.b % g.W - r.a % g.W) / 2)) : Math.floor((r.a % g.W + r.b % g.W) / 2)));
  return out;
}
function roadSite(g, p, c) {
  let d = Infinity;
  for (const b of g.buildings.values()) if (b.owner === p.id || g.isAllied(p.id, b.owner)) d = Math.min(d, dist2(g, b.cell, c));
  d = Math.sqrt(d) / g.scale;
  return d > ROAD.far ? 0 : d < 25 ? d / 25 : 1 + (Math.min(d, 55) - 25) / 60;
}
function pickInterior(g, p, type) {
  const cx = Math.round(g.mitteX(p)), cy = Math.round(p.sumY / p.territory);
  const compare = g.roadTrade() && p.skill >= 1 ? p.skill >= 2 ? 6 : 3 : 0;
  let spare = -1, best = -1, bv = -1, seen = 0;
  for (let tries = 0; tries < 60; tries++) {
    const r = (10 + tries * 2.2) * g.scale;
    const c = cellAt(g, cx + Math.round((g.rng() - 0.5) * r * 2), cy + Math.round((g.rng() - 0.5) * r * 2));
    if (c < 0 || g.owner[c] !== p.id || p.border.has(c) || g.canBuild(p.id, c, type) !== null) continue;
    if ((g.terrain[c] & 7) === T_PLAIN) {
      if (!compare) return c;
      const v = roadSite(g, p, c);
      if (v > bv) {
        bv = v;
        best = c;
      }
      if (++seen >= compare) break;
    } else spare = c;
  }
  return best >= 0 ? best : spare;
}
function pickCoast(g, p) {
  for (const c of ownCoast(g, p, 40)) if (g.canBuild(p.id, c, "port") === null) return c;
  return -1;
}
function pickFort(g, p, m, foe) {
  const e = m.nb.get(foe);
  if (!e) return -1;
  const own = [], mids = roadMids(g, p.id);
  for (const b of g.buildings.values()) if (b.owner === p.id) own.push(b);
  const cx = g.mitteX(p), cy = p.sumY / p.territory;
  let best = -1, bv = -Infinity;
  for (let k = 1; k < e.length; k++) {
    const x0 = e[k] % g.W, y0 = e[k] / g.W | 0, wx = g.dX(cx - x0), len = hypot(wx, cy - y0) || 1;
    for (const d of [8, 16]) {
      const c = cellAt(g, Math.round(x0 + wx / len * d * g.scale), Math.round(y0 + (cy - y0) / len * d * g.scale));
      if (c < 0 || g.owner[c] !== p.id || g.canBuild(p.id, c, "fort") !== null) continue;
      let v = g.rng() * 0.5, covered = false;
      for (const b of own) {
        const q = dist2(g, b.cell, c) / g.cellArea;
        if (b.type === "fort" && q < 45 * 45) {
          covered = true;
          break;
        }
        if (b.type !== "fort" && q < 30 * 30) v += 0.6;
      }
      for (const r of mids) if (dist2(g, r, c) / g.cellArea < 25 * 25) {
        v += 0.4;
        break;
      }
      if (!covered && v > bv) {
        bv = v;
        best = c;
      }
    }
  }
  return best;
}
function pickSam(g, p) {
  const own = [], sams = [];
  for (const b of g.buildings.values()) if (b.owner === p.id) {
    if (b.type === "sam") sams.push(b.cell);
    else if (b.type !== "fort") own.push(b);
  }
  const R = quad(45 * g.scale);
  const open = own.filter((b) => !sams.some((c) => dist2(g, c, b.cell) < R));
  if (!open.length) return -1;
  const mid = open[Math.floor(g.rng() * open.length)].cell;
  for (let tries = 0; tries < 24; tries++) {
    const a = g.rng() * Math.PI * 2, d = (13 + tries * 0.7) * g.scale;
    const c = cellAt(g, mid % g.W + Math.round(cos(a) * d), (mid / g.W | 0) + Math.round(sin(a) * d));
    if (c >= 0 && g.owner[c] === p.id && g.canBuild(p.id, c, "sam") === null) return c;
  }
  return -1;
}
function ownCoast(g, p, max2) {
  const out = [];
  if (p.territory < 1 || !p.coastCells) return out;
  const cx = g.mitteX(p), cy = p.sumY / p.territory;
  const r1 = Math.sqrt(p.territory) * 1.6 + 12 * g.scale;
  for (let tries = 0; tries < max2 * 14 && out.length < max2; tries++) {
    const a = g.rng() * Math.PI * 2, dx = cos(a), dy = sin(a);
    for (let r = r1 * g.rng(), k = 0; k < 24; k++, r++) {
      const c = cellAt(g, Math.round(cx + dx * r), Math.round(cy + dy * r));
      if (c < 0) break;
      if (g.owner[c] === p.id && g.coastal[c]) {
        out.push(c);
        break;
      }
    }
  }
  return out;
}
var coasts = /* @__PURE__ */ new WeakMap();
function allCoasts(g) {
  let list = coasts.get(g);
  if (!list) {
    const a = [];
    for (let i2 = 0; i2 < g.N; i2++) if (g.coastal[i2] && !g.isRiver(i2)) a.push(i2);
    coasts.set(g, list = Int32Array.from(a));
  }
  return list;
}
function farCoasts(g, p, reach, far, ok) {
  const coast = ownCoast(g, p, 12), out = [];
  if (!coast.length) return out;
  const gap = (c) => {
    let d = Infinity;
    for (const o of coast) d = Math.min(d, dist2(g, o, c));
    return Math.sqrt(d) / g.scale;
  };
  for (let tries = 0; tries < 160 && out.length < 6; tries++) {
    const r = (6 + tries / 160 * (Math.min(110, reach) - 6)) * g.scale;
    const o = coast[Math.floor(g.rng() * coast.length)], a = g.rng() * Math.PI * 2, d = r * Math.sqrt(g.rng());
    const c = cellAt(g, o % g.W + Math.round(cos(a) * d), (o / g.W | 0) + Math.round(sin(a) * d));
    if (c >= 0 && g.coastal[c] && g.owner[c] !== p.id && !g.isRiver(c) && ok(c)) out.push([c, gap(c)]);
  }
  if (!far || out.length >= 3) return out;
  const all = allCoasts(g).filter((c) => g.owner[c] !== p.id);
  for (let tries = 0; tries < 120 && all.length; tries++) {
    const c = all[Math.floor(g.rng() * all.length)];
    const d = gap(c);
    if (d <= reach && ok(c)) out.push([c, d]);
  }
  return out;
}
function riverCrossing(g, p, rate) {
  const step = Math.max(1, Math.floor(p.border.size / 250));
  let best = -1, bv = 0, i2 = Math.floor(g.rng() * step);
  for (const c of p.border) {
    if (i2++ % step) continue;
    const cx = c % g.W, cy = c / g.W | 0;
    for (let d = 0; d < 4; d++) {
      const dx = d === 0 ? 1 : d === 1 ? -1 : 0, dy = d === 2 ? 1 : d === 3 ? -1 : 0;
      let x2 = cx + dx, y = cy + dy, k = 0, j = cellAt(g, x2, y);
      if (j < 0 || !g.isRiver(j)) continue;
      while (k++ < 6 * g.scale && j >= 0 && g.isRiver(j)) {
        x2 += dx;
        y += dy;
        j = cellAt(g, x2, y);
      }
      if (j < 0 || !g.isLand(j) || g.isRiver(j)) continue;
      const o = g.owner[j];
      if (o === p.id || o && g.isAllied(p.id, o)) continue;
      const v = o ? rate(o) : 10 + g.rng();
      if (v > bv) {
        bv = v;
        best = j;
      }
    }
  }
  return best;
}

// src/game/ai/economy.ts
function options(g, p, m, s) {
  const c = p.counts, out = [];
  const R = g.rules, max2 = g.maxTroops(p), grow = 20 + max2 * 95e-4, drill = 1 + 0.12 * (p.lv?.barracks ?? c.barracks);
  const add = (type, gain, weight) => {
    if (!g.buildable(type)) return;
    const cost = g.buildCost(p, type);
    out.push({ type, up: false, cost, worth: gain * weight / cost });
  };
  const up = (type, gain) => {
    if (!c[type] || !UPGRADABLE.includes(type) || g.typeLevel(p.id, type) >= Math.min(s.maxLevel, R.maxLevel)) return;
    const cost = g.upgradeCostType(p.id, type);
    out.push({ type, up: true, cost, worth: gain / cost });
  };
  const land = p.landValue * 0.015, soldier = 0.8 + 0.4 * m.agg;
  const city = (25 + 7 * (g.roadTrade() ? 1 : 0)) * R.income + 140 * drill * soldier * R.growth;
  const road = g.roadTrade() ? 1 : 0;
  add("market", (60 + 0.25 * land + 9 * road) * R.income, 0.9 + 0.5 * m.trade);
  add("city", city, 1.5);
  add("barracks", 0.12 * grow * soldier * R.growth, 1);
  if (p.coastCells > 8 * g.scale && (R.trade || c.port < 1)) {
    let partners = 0;
    for (const q of p.allies.keys()) partners += g.players[q].counts.port;
    add("port", (!R.trade ? 15 : c.port === 1 ? 190 : c.port + partners > 0 ? 125 : 105) / (1 + c.port * 0.08), 0.7 + 0.5 * m.trade + 0.5 * m.sea);
  }
  up("city", 0.5 * c.city * city);
  up("barracks", 0.5 * c.barracks * 0.12 * grow * soldier * R.growth);
  return out;
}
function build3(g, p, m, s) {
  m.buildAt = g.tick + Math.floor(s.build * (0.7 + 0.8 * g.rng()) * SEC);
  const c = p.counts, land = p.territory / g.cellArea, W = g.arena ? 0.5 : 1;
  if (land < 200) return;
  if (g.arena?.airOnly && c.airport < 1) {
    place(g, p, m, "airport", 0);
    return;
  }
  if (safety(g, p, m, s, land * (g.arena ? 3 : 1))) return;
  if (p.skill >= 1) taxes(g, p, s);
  const list = options(g, p, m, s);
  if (!list.length) return;
  const slip = p.skill === 0 ? 0.9 : p.skill === 1 ? 0.35 : 0.08;
  for (const o of list) o.worth *= 1 - slip * chance(p.id, o.type.length * 7 + (o.up ? 1 : 0), Math.floor(g.tick / 600));
  list.sort((a, b) => b.worth - a.worth);
  const best = list[0];
  if (best.worth < 1 / 700) {
    if (p.gold > 25e4 * W) splurge(g, p, m, s);
    return;
  }
  if (p.gold >= best.cost) {
    spend(g, p, m, best);
    return;
  }
  const now = list.find((o) => p.gold >= o.cost && o.worth > best.worth * 0.7);
  if (now) spend(g, p, m, now);
}
function spend(g, p, m, o) {
  if (!o.up) {
    place(g, p, m, o.type, 0);
    return;
  }
  for (const b of g.buildings.values()) if (b.owner === p.id && b.type === o.type) {
    g.upgradeBuilding(p.id, b.cell);
    return;
  }
}
function place(g, p, m, type, foe) {
  if (!g.buildable(type) || p.gold < g.buildCost(p, type)) return false;
  const cell = type === "fort" ? pickFort(g, p, m, foe) : type === "port" ? pickCoast(g, p) : type === "sam" ? pickSam(g, p) : pickInterior(g, p, type);
  return cell >= 0 && g.build(p.id, cell, type);
}
function safety(g, p, m, s, land) {
  const c = p.counts, gold = p.gold;
  const inc = attackers(g, p.id);
  let foe = 0, ft = 0;
  for (const [o, t] of inc) if (t > ft) {
    ft = t;
    foe = o;
  }
  if (!foe) {
    for (const o of m.nb.keys()) if (o && !g.isAllied(p.id, o) && g.players[o].alive) {
      const t = guess(g, p, s, g.players[o]);
      if (t > ft) {
        ft = t;
        foe = o;
      }
    }
    if (ft < p.troops * (1.9 - m.care)) foe = 0;
  }
  if (inc.size && ft < p.troops * 0.25) foe = 0;
  const forts = 1 + Math.floor(land / 7e3) + (inc.size ? 1 : 0) + (m.care > 0.7 ? 1 : 0);
  if (foe && (c.city + c.market > 1 || ft > p.troops * 0.5 && inc.size) && c.fort < forts && gold > g.buildCost(p, "fort") * (inc.size ? 1 : 2) && place(g, p, m, "fort", foe)) return true;
  if (land < 900) return false;
  const bombed = p.bombedAt !== void 0 && g.tick - p.bombedAt < 300 * SEC;
  const silos = g.players.some((q) => q.alive && q.id !== p.id && q.counts.silo > 0 && !g.isAllied(p.id, q.id));
  const sams = (bombed ? 2 : silos || m.care > 0.8 ? 1 : 0) + Math.floor(c.city / 3);
  if ((bombed || silos) && c.city + c.market > 2 && c.sam < sams && gold > g.buildCost(p, "sam") * (bombed ? 1 : 1.6) && place(g, p, m, "sam", 0)) return true;
  if (p.skill < 1) return false;
  if (c.market + c.city < 3 && !g.arena) return false;
  if (c.airport < (p.skill >= 2 && land > 2e4 ? 2 : 1) && gold > g.buildCost(p, "airport") * 1.8 && place(g, p, m, "airport", 0)) return true;
  if (c.silo < (p.skill >= 2 && land > 6e3 ? 2 : 1) && land > 1500 && gold > g.buildCost(p, "silo") * (2 - 0.7 * Math.max(m.agg, m.spite)) && place(g, p, m, "silo", 0)) return true;
  return false;
}
function splurge(g, p, m, s) {
  const order = m.agg > 0.55 ? ["silo", "airport", "fort", "sam"] : ["sam", "fort", "silo", "airport"];
  for (const t of order) {
    if (!p.counts[t] || g.typeLevel(p.id, t) >= Math.min(s.maxLevel, g.rules.maxLevel) || p.gold < g.upgradeCostType(p.id, t) * 1.5) continue;
    spend(g, p, m, { type: t, up: true, cost: 0, worth: 0 });
    return;
  }
  if (p.counts.sam < 2 + p.counts.city / 2) place(g, p, m, "sam", 0);
}
function taxes(g, p, s) {
  if (!p.counts.market || p.skill < 1) return;
  const fill = p.troops / g.maxTroops(p);
  const want = fill > 0.85 ? 1 : fill < 0.6 && s.maxLevel >= 5 && p.gold > 3e4 ? -1 : fill < 0.75 ? 0 : 9;
  if (want === 9) return;
  let n = 0, high = p.lv?.taxHigh ?? 0;
  for (const b of g.buildings.values()) {
    if (b.type !== "market" || b.owner !== p.id || (b.tax ?? 0) === want) continue;
    if (want === 1 && (b.tax ?? 0) === 0 && ++high > 5) return;
    g.setTax(p.id, b.cell, want > (b.tax ?? 0) ? 1 : -1);
    if (++n >= 2) return;
  }
}
function recruit(g, p, reserve) {
  if (p.skill < 1 || p.gold < 4e3) return false;
  const max2 = g.maxTroops(p);
  if (p.troops > max2 * 0.6) return false;
  for (const b of g.buildings.values()) {
    if (b.owner !== p.id || (b.cd ?? 0) > g.tick) continue;
    if (b.type === "barracks" && p.gold - max2 * 0.15 * g.priceFactor > reserve && typeof g.levy(p.id, b.cell) === "number") return true;
    if (p.skill >= 2 && b.type === "city" && p.gold - max2 * 0.15 * g.priceFactor > reserve * 2 && typeof g.armCity(p.id, b.cell) === "number") return true;
  }
  return false;
}
function alarm(g, p) {
  if (!p.counts.fort) return;
  for (const b of g.buildings.values()) {
    if (b.type !== "fort" || b.owner !== p.id || (b.cd ?? 0) > g.tick) continue;
    const x2 = b.cell % g.W, y = b.cell / g.W | 0, R = g.buildingRange(b) * 1.1;
    if (g.attacks.some((a) => a.target === p.id && a.fx >= 0 && a.troops > p.troops * 0.08 && quad(g.dX(a.fx - x2)) + quad(a.fy - y) < R * R)) {
      g.fortAlarm(p.id, b.cell);
      return;
    }
  }
}

// src/game/ai/war.ts
var canHit = (g, p, o) => o > 0 && g.players[o].alive && !g.isAllied(p.id, o) && (g.players[o].isBot || g.tick >= g.peaceUntil);
var sharp = (p) => p.skill === 0 ? 0.1 : p.skill === 1 ? 0.6 : 1;
function startWar(g, p, m, s, o) {
  p.warTarget = o;
  p.warUntil = g.tick + Math.floor(s.war * (0.7 + 0.6 * m.agg) * SEC);
  m.goal = 0;
  m.warLand = g.players[o].territory;
  m.lastWar = g.tick;
}
function warScore(g, p, m, s, e, width) {
  const w = worldOf(g), home = threat(g, p, m, s, e.id) * (0.25 + 0.5 * m.care);
  const mine = Math.max(p.troops * 0.35, p.troops - home) + g.growthPerSecond(p) * 12 + 200;
  let v = mine / power(g, p, s, e);
  if (width) v *= Math.max(0.65, Math.min(1.2, 0.5 + Math.sqrt(width / g.scale) / 12));
  v *= Math.max(0.6, Math.min(1.8, hoch((p.troops / Math.max(1, p.territory / g.cellArea) + 1.2) / (guess(g, p, s, e) / Math.max(1, e.territory / g.cellArea) + 1.2), s.thin)));
  if (busyWith(g, e.id, p.id)) v *= 1.25 + 0.25 * (1 - m.loyal);
  if (e.allies.size) v *= 1 - 0.1 * Math.min(3, e.allies.size) * (0.5 + m.care);
  if (e.infamyUntil > g.tick) v *= 1.6;
  if (g.isTraitor(e.id)) v *= 1.25;
  v *= hoch(g.rules.defense, -0.7);
  v *= 1 - (m.view.get(e.id) ?? 0) / (170 - 70 * m.spite);
  if (w.brake && p.id !== w.leader) {
    if (e.id === w.leader) v *= 1 + w.brake * (0.5 + 1.6 * Math.min(2.5, w.crowd)) * (p.skill === 0 ? 0.3 : 1);
    else v *= 1 - 0.3 * w.brake;
  }
  for (const q of p.allies.keys()) if (g.attacks.some((a) => a.attacker === q && a.target === e.id)) {
    v *= 1.2;
    break;
  }
  const c = e.counts;
  v *= 1 + Math.min(0.2, 0.03 * (c.city + c.market + c.port) + (e.roadGold ?? 0) / 1e3) - Math.min(0.25, 0.06 * c.fort * (1 - m.agg));
  if (e.territory < p.territory * 0.15) v *= 1.15;
  if (e.id === m.goal) v *= 1.1;
  if (!e.isBot && g.gentle) v *= 0.75;
  return v * (0.94 + 0.12 * chance(p.id, e.id, Math.floor(g.tick / (20 * SEC))));
}
var nerve = (m, s) => s.need * (0.85 + 0.35 * m.care - 0.25 * m.agg);
function joinAgainstLeader(g, p, m, s) {
  const w = worldOf(g), o = w.leader, e = m.nb.get(o);
  if (w.brake < 0.3 || o === p.id || o === p.warTarget || p.skill === 0 || !e || !canHit(g, p, o)) return;
  if (p.troops < g.maxTroops(p) * 0.25 || warScore(g, p, m, s, g.players[o], e[0]) < nerve(m, s) * 1.15) return;
  startWar(g, p, m, s, o);
  m.restUntil = 0;
}
function send2(g, p, m, s, o, share) {
  const keep = threat(g, p, m, s, o) * (0.2 + 0.45 * m.care) * (o ? s.guardWar : s.guard);
  const ratio = Math.min(share, s.ratio, 1 - keep / Math.max(1, p.troops));
  if (ratio < 0.06) return false;
  const cell = frontCell(g, p, m, o, sharp(p));
  return cell >= 0 && g.orderAttack(p.id, cell, ratio) !== "none";
}
function defend(g, p, m, s) {
  const inc = attackers(g, p.id);
  for (const o of m.seen.keys()) if (!inc.has(o)) m.seen.delete(o);
  for (const ms of g.missiles) if (ms.target === p.id && ms.owner) feel(m, ms.owner, ms.type === "nuke" ? -12 : -4);
  if (!inc.size) return false;
  let foe = 0, ft = 0, sum = 0;
  for (const [o, t] of inc) {
    if (!m.seen.has(o)) {
      m.seen.set(o, g.tick + s.react[0] + Math.floor(g.rng() * (s.react[1] - s.react[0])));
      feel(m, o, -10 - 10 * m.spite);
    }
    if (g.tick < m.seen.get(o)) continue;
    feel(m, o, -1.5);
    sum += t;
    if (t > ft) {
      ft = t;
      foe = o;
    }
  }
  if (!foe) return false;
  if (p.skill >= 1) alarm(g, p);
  const big = sum > p.troops * 0.35;
  if (big) recruit(g, p, 0);
  if (p.skill >= 1 && big && marching(g, p.id, 0) > p.troops * 0.2) g.retreat(p.id, 0);
  if (p.skill >= 1 && sum > p.troops * 0.9 && marching(g, p.id, -1) > 0) {
    for (const o of new Set(g.attacks.filter((a) => a.attacker === p.id && a.target && a.target !== foe).map((a) => a.target))) g.retreat(p.id, o);
    if (p.warTarget && p.warTarget !== foe) p.warTarget = 0;
  }
  if (sum > p.troops * 0.7 && p.skill >= 1 && g.rng() < 0.25) for (const q of p.allies.keys()) {
    if (!g.players[q].isBot && (m.asked.get(-q) ?? 0) > g.tick) continue;
    if (g.callForHelp(p.id, q)) {
      m.asked.set(-q, g.tick + 90 * SEC);
      break;
    }
  }
  const e = g.players[foe];
  if (!e.alive || g.isAllied(p.id, foe) || marching(g, p.id, foe) > ft) return false;
  const left = p.troops - ft;
  if (left < guess(g, p, s, e) * (p.skill === 0 ? 0.3 : 0.55)) return false;
  let at = -1, bt = 0;
  for (const a of g.attacks) if (a.attacker === foe && a.target === p.id && a.fx >= 0 && a.troops > bt) {
    bt = a.troops;
    at = Math.floor(a.fy) * g.W + Math.floor(a.fx);
  }
  const cell = m.nb.has(foe) ? frontCell(g, p, m, foe, sharp(p), at) : -1;
  if (cell < 0) return false;
  const weak = p.troops > guess(g, p, s, e) * 1.3;
  const ratio = Math.max(0.1, Math.min(weak ? Math.max(0.5, s.ratio) : 0.6, ft * 1.15 / p.troops + (weak ? 0.15 : 0)));
  if (g.orderAttack(p.id, cell, ratio) === "none") return false;
  if (p.warTarget !== foe && (weak || !p.warTarget)) startWar(g, p, m, s, foe);
  return true;
}
function advance(g, p, m, s) {
  const fill = p.troops / g.maxTroops(p), free = m.nb.has(0);
  joinAgainstLeader(g, p, m, s);
  if (p.warTarget && fight(g, p, m, s, fill)) return;
  const early = g.tick < 60 * SEC, alone = ![...m.nb.keys()].some((o) => canHit(g, p, o));
  if (free && fill > (alone ? s.grow * 0.7 : s.grow) && marching(g, p.id, 0) < Math.max(4e3, m.nb.get(0)[0] * 40 / g.scale)) {
    const n = g.options.directed === false ? 1 : fill > 0.75 ? 3 : fill > 0.5 ? 2 : 1;
    let sent = false;
    for (let k = 0; k < n; k++) sent = send2(g, p, m, s, 0, alone ? 0.45 : 0.3) || sent;
    if (sent && (early || alone || fill < 0.6)) return;
  }
  if (g.tick < 30 * SEC && !g.arena) return;
  if (g.tick >= m.restUntil) {
    let best = 0, bv = 0;
    for (const [o, e] of m.nb) {
      if (!canHit(g, p, o)) continue;
      const v = warScore(g, p, m, s, g.players[o], e[0]);
      if (v > bv) {
        bv = v;
        best = o;
      }
    }
    const calm = Math.min(1, (g.tick - m.lastWar) / (120 * SEC));
    let need = nerve(m, s) * (1 - 0.3 * calm * (fill > 0.8 ? 1 : 0.4));
    if (free) need *= p.skill === 0 ? 1.8 : 1.35;
    if (g.arena) need = Math.min(need, 0.6);
    if (best && bv > need) {
      if (m.goal !== best) {
        m.goal = best;
        m.goalAt = g.tick;
      }
      if (fill > s.strike || bv > need * 1.5) {
        startWar(g, p, m, s, best);
        send2(g, p, m, s, best, s.ratio);
      }
      return;
    }
    if (m.goal && g.tick - m.goalAt > 40 * SEC) m.goal = 0;
  }
  if (fill > (free ? 0.5 : 0.35)) overseas(g, p, m, s, fill);
}
function fight(g, p, m, s, fill) {
  const o = p.warTarget, e = g.players[o];
  const stop = () => {
    p.warTarget = 0;
    return false;
  };
  if (!canHit(g, p, o)) return stop();
  m.lastWar = g.tick;
  const touch = m.nb.has(o), out = marching(g, p.id, o);
  if (!touch && !out) return stop();
  const w = worldOf(g);
  const mine = power(g, p, s, p) + out, his = power(g, p, s, e) / (o === w.leader ? 1 + w.brake * Math.min(2, w.crowd) * 0.7 : 1);
  if (mine < his * (0.62 - 0.3 * m.agg)) {
    if (p.skill >= 1) g.retreat(p.id, o);
    m.restUntil = g.tick + Math.floor((15 + 25 * m.care) * SEC);
    return stop();
  }
  if (g.tick > p.warUntil) {
    const gain = e.territory < m.warLand * 0.9;
    if (!gain && mine < his * 1.5) {
      m.restUntil = g.tick + Math.floor((8 + 20 * m.care) * SEC);
      return stop();
    }
    p.warUntil = g.tick + Math.floor(s.war * 0.6 * SEC);
    m.warLand = e.territory;
  }
  recruit(g, p, 15e3 * m.trade);
  const winning = mine > his * 1.6;
  if (touch && fill > s.push * (winning ? 0.6 : 1) && (out < p.troops || winning)) {
    const waves = g.options.directed === false || p.skill === 0 ? 1 : fill > 0.7 ? 3 : fill > 0.45 ? 2 : 1;
    for (let k = 0; k < waves; k++) send2(g, p, m, s, o, s.ratio * (waves > 1 ? 0.6 : 0.8));
  }
  return !(m.nb.has(0) && fill > 0.55);
}
function overseas(g, p, m, s, fill) {
  if (g.tick < m.seaAt || g.boatsOf(p.id) >= g.maxBoats(p)) return;
  const shut = ![...m.nb.keys()].some((o) => !g.isAllied(p.id, o));
  m.seaAt = g.tick + Math.floor((shut ? 4 : 26 - 16 * m.sea) * (0.7 + 0.6 * g.rng()) * (p.skill === 0 ? 1.8 : 1) * SEC);
  const rate = (o) => canHit(g, p, o) ? warScore(g, p, m, s, g.players[o], 0) - s.need * (shut ? 0.75 : 1) : -1;
  const memo = /* @__PURE__ */ new Map();
  const worth2 = (o) => {
    let v = memo.get(o);
    if (v === void 0) memo.set(o, v = rate(o));
    return v;
  };
  const across = riverCrossing(g, p, worth2);
  if (across >= 0 && g.orderAttack(p.id, across, Math.min(s.ratio, g.owner[across] ? 0.45 : 0.3)) !== "none") return;
  if (!p.coastCells) return;
  const giant = shut && p.territory > g.totalLand * 0.6;
  const reach = giant ? Infinity : 55 + (shut ? 95 + Math.min(300, (g.tick - m.lastWar) / (0.4 * SEC)) : 0) + (m.sea > 0.8 ? 25 : 0);
  const home = g.landmass[p.border.values().next().value ?? -1] ?? -1;
  const fits = (c) => {
    const o = g.owner[c];
    return o ? worth2(o) > 0 && (shut || !m.nb.has(o)) : g.landmass[c] !== home || !m.nb.has(0);
  };
  const list = farCoasts(g, p, reach, shut, fits).map(([c, d]) => {
    const o = g.owner[c];
    return { c, o, v: (o ? worth2(o) : 5 + g.rng()) / (1 + d / 120) };
  }).sort((a, b) => b.v - a.v || a.c - b.c);
  const isles = /* @__PURE__ */ new Set();
  for (const { c, o } of list) {
    if (o && fill < 0.5) return;
    if (isles.has(g.landmass[c])) continue;
    isles.add(g.landmass[c]);
    if (g.orderBoat(p.id, c, giant ? 0.15 : o ? Math.min(0.5, s.ratio) : 0.2) === "boat" && o && !p.warTarget) startWar(g, p, m, s, o);
    if (!giant || isles.size > 3) return;
  }
}

// src/game/ai/diplomacy.ts
var maxAllies = (m) => m.social > 0.7 ? 3 : m.social > 0.35 ? 2 : 1;
function losingTo(g, p, s, f) {
  return g.relation(p.id, f.id) === "war" && power(g, p, s, p) < power(g, p, s, f) * 0.75;
}
function allyValue(g, p, m, s, f) {
  if (!f.alive || f.isBot && f.skill === 3) return -9;
  if (f.infamyUntil > g.tick && m.care < 0.9) return -9;
  const w = worldOf(g);
  const inc = attackers(g, p.id);
  let pressure = 0, common = false;
  for (const [o, t] of inc) if (o !== f.id) {
    pressure += t;
    if (g.attacks.some((a) => a.target === o && a.attacker === f.id)) common = true;
  }
  if (p.warTarget && p.warTarget !== f.id && g.attacks.some((a) => a.attacker === f.id && a.target === p.warTarget)) common = true;
  const losing = losingTo(g, p, s, f);
  let v = -0.42 + 0.6 * m.social;
  v += 0.4 * Math.min(1.5, power(g, p, s, f) / power(g, p, s, p)) * (0.6 + 0.6 * m.care);
  if (pressure > p.troops * 0.25) v += 0.5;
  if (common) v += 0.4;
  if (w.brake) v += f.id === w.leader ? -0.9 * w.brake : p.id === w.leader ? 0 : 0.4 * w.brake;
  v += (m.view.get(f.id) ?? 0) / 60;
  if (g.isTraitor(f.id) && p.skill >= 1) v -= 0.7;
  if (losing) v += 0.45 + 0.4 * m.care;
  else {
    if (p.warTarget === f.id) v -= 0.9;
    else if (m.goal === f.id) v -= 0.5;
    if (g.relation(p.id, f.id) === "war") v -= 0.4 + 0.4 * m.spite;
  }
  return v + (chance(p.id, f.id, Math.floor(g.tick / (40 * SEC))) - 0.5) * 0.3;
}
function answer(g, p, m, s, from) {
  const yes = p.allies.size < maxAllies(m) && allyValue(g, p, m, s, g.players[from]) > 0.25;
  if (yes) {
    g.acceptAlliance(from, p.id);
    if (p.warTarget === from) p.warTarget = 0;
    if (m.goal === from) m.goal = 0;
  } else {
    g.declineAlliance(from, p.id);
    feel(m, from, 2);
  }
  return yes;
}
function diplomacy(g, p, m, s) {
  m.dipAt = g.tick + Math.floor((2 + 2 * g.rng()) * SEC);
  for (const [o, v] of m.view) {
    const n = v * (v < 0 ? 0.994 + 4e-3 * m.spite : 0.993);
    if (Math.abs(n) < 1) m.view.delete(o);
    else m.view.set(o, n);
  }
  for (const q of p.allies.keys()) if ((m.view.get(q) ?? 0) < 35) feel(m, q, 0.5);
  if (g.teams) {
    helpAllies(g, p, m, s);
    return;
  }
  if (!g.rules.alliances) return;
  for (const o of g.offers) {
    if (o.to !== p.id) continue;
    const age = 30 * SEC - (o.expires - g.tick);
    if (age < (1 + chance(p.id, o.from, o.expires) * (p.skill === 2 ? 3 : 7)) * SEC) continue;
    answer(g, p, m, s, o.from);
    break;
  }
  helpAllies(g, p, m, s);
  if (betray(g, p, m, s)) return;
  propose(g, p, m, s);
}
function helpAllies(g, p, m, s) {
  const loyal = g.teams ? 1 : m.loyal;
  const max2 = g.maxTroops(p);
  for (const q of p.allies.keys()) {
    const e = g.players[q], called = m.helpFor === q && m.helpUntil > g.tick;
    const inc = attackers(g, q);
    let foe = 0, ft = 0, sum = 0;
    for (const [o, t] of inc) {
      sum += t;
      if (t > ft) {
        ft = t;
        foe = o;
      }
    }
    if (!called && sum < e.troops * 0.8) {
      if (e.gold < p.gold * 0.12 && p.gold > 18e4 && m.social > 0.5 && g.rng() < 0.06) {
        g.donateGold(p.id, q, 0.1);
        return;
      }
      continue;
    }
    if (g.rng() > (called ? 0.5 : 0.12) * (0.3 + loyal)) continue;
    if (called) m.helpFor = 0;
    if (p.troops < max2 * 0.35 || g.incomingAttacks(p.id) > p.troops * 0.3) return;
    if (foe && !g.isAllied(p.id, foe) && m.nb.has(foe) && !p.warTarget && p.skill >= 1 && power(g, p, s, p) > power(g, p, s, g.players[foe]) * 0.6) {
      startWar(g, p, m, s, foe);
      return;
    }
    if (e.troops < p.troops * 1.5) g.donate(p.id, q, 0.1 + 0.08 * loyal);
    return;
  }
}
function betray(g, p, m, s) {
  const w = worldOf(g), fill = p.troops / g.maxTroops(p);
  if (p.skill < 1 || p.warTarget || fill < 0.5) return false;
  const boxed = fill > 0.9 && m.nb.size > 0 && [...m.nb.keys()].every((o) => o > 0 && g.isAllied(p.id, o));
  for (const [q, until] of p.allies) {
    const e = g.players[q];
    if (!m.nb.has(q) || until - g.tick < 45 * SEC) continue;
    if (!e.isBot && (g.gentle || g.tick < g.peaceUntil)) continue;
    const edge = power(g, p, s, p) / power(g, p, s, e);
    const tyrant = q === w.leader && w.brake > 0.45 && w.crowd + p.troops / (e.troops + 1e3) > 1.2;
    if (!tyrant) {
      if (m.loyal > (boxed ? 0.9 : 0.6) || fill < 0.6) continue;
      if (edge < (boxed ? 1.2 : 1.8) + 1.5 * m.loyal || (m.view.get(q) ?? 0) > 60 * (1 - m.loyal) + 25) continue;
    }
    if (g.rng() > (tyrant || boxed ? 0.08 : 0.05) * (1.1 - m.loyal)) continue;
    g.breakAlliance(p.id, q);
    startWar(g, p, m, s, q);
    return true;
  }
  return false;
}
function propose(g, p, m, s) {
  if (g.tick < p.nextOffer || g.tick < 25 * SEC || p.allies.size >= maxAllies(m)) return;
  p.nextOffer = g.tick + Math.floor((15 + 25 * g.rng()) * SEC);
  let best = 0, bv = 0.5;
  const inc = attackers(g, p.id);
  for (const o of /* @__PURE__ */ new Set([...m.nb.keys(), ...inc.keys()])) {
    if (!o || g.isAllied(p.id, o) || (m.asked.get(o) ?? 0) > g.tick || g.hasOffer(p.id, o)) continue;
    const e = g.players[o];
    if (o === p.warTarget && !losingTo(g, p, s, e)) continue;
    const v = allyValue(g, p, m, s, e);
    if (v > bv) {
      bv = v;
      best = o;
    }
  }
  if (!best) return;
  g.offerAlliance(p.id, best);
  m.asked.set(best, g.tick + (g.players[best].isBot ? 120 : 240) * SEC);
  p.nextOffer = g.tick + 40 * SEC;
}

// src/game/ai/weapons.ts
function enemyOf(g, p, m) {
  const ok = (o) => o > 0 && g.players[o].alive && !g.isAllied(p.id, o) && g.players[o].territory > 0 && (g.players[o].isBot || g.tick >= g.peaceUntil);
  if (ok(p.warTarget)) return p.warTarget;
  let foe = 0, ft = 0;
  for (const [o, t] of attackers(g, p.id)) if (t > ft && ok(o)) {
    ft = t;
    foe = o;
  }
  if (foe) return foe;
  if (m.spite > 0.5) {
    for (const [o, v] of m.view) if (v < -45 && ok(o)) return o;
  }
  const w = worldOf(g);
  return w.brake > 0.3 && w.leader !== p.id && ok(w.leader) && p.skill >= 1 ? w.leader : 0;
}
function bombs(g, p, m) {
  if (!p.counts.silo || g.tick < p.nextBomb || p.gold < g.weaponCost("bomb") * 2.5 || !(g.rules.bombs || g.rules.nukes)) return false;
  const foe = enemyOf(g, p, m);
  if (!foe) return false;
  const e = g.players[foe], w = worldOf(g);
  const rage = w.leader === foe && w.brake > 0.4 || (m.view.get(foe) ?? 0) < -60 || m.agg > 0.85;
  const type = g.rules.nukes && p.skill >= 1 && rage && e.territory / g.cellArea > 2500 && p.gold > g.weaponCost("nuke") * (p.skill === 2 ? 1.4 : 2) ? "nuke" : "bomb";
  if (!g.weaponAllowed(type)) return false;
  const list = [], knots = /* @__PURE__ */ new Map();
  if (e.roadGold && p.skill >= 1) {
    for (const r of g.roadNet()) if (!r.cut) for (const c of [r.a, r.b]) knots.set(c, (knots.get(c) ?? 0) + 1);
  }
  let total = 0;
  for (const b of g.buildings.values()) {
    if (b.owner !== foe) continue;
    let v = b.type === "silo" ? 4 : b.type === "city" ? 3 : b.type === "barracks" ? 2.5 : b.type === "fort" ? p.warTarget === foe ? 3 : 1 : 1;
    v += 0.4 * Math.max(0, (knots.get(b.cell) ?? 0) - 1);
    if (p.skill >= 2) {
      for (const q of g.buildings.values()) if (q.type === "sam" && q.owner === foe && dist2(g, q.cell, b.cell) < quad(SAM.range * g.scale)) {
        v *= 0.25;
        break;
      }
    }
    list.push([b.cell, v]);
    total += v;
  }
  if (!list.length) return false;
  let x2 = g.rng() * total, aim = list[0][0];
  for (const [c, v] of list) {
    x2 -= v;
    if (x2 <= 0) {
      aim = c;
      break;
    }
  }
  const spread = [16, 11, 7][Math.min(2, p.skill)] * g.scale;
  for (let tries = 0; tries < 8; tries++) {
    const a = g.rng() * Math.PI * 2, d = spread * Math.sqrt(g.rng());
    const c = cellAt(g, aim % g.W + Math.round(cos(a) * d), (aim / g.W | 0) + Math.round(sin(a) * d));
    if (c < 0 || g.owner[c] !== foe || g.cellFlightBlocked(p.id, c)) continue;
    const near2 = WEAPONS[type].radius * 2.5 * g.scale;
    if (g.missiles.some((q) => quad(g.dX(q.tx - c % g.W)) + quad(q.ty - (c / g.W | 0)) < near2 * near2)) continue;
    if (g.canLaunch(p.id, c, type) === null && g.launchMissile(p.id, c, type) || type === "nuke" && g.launchMissile(p.id, c, "bomb")) {
      p.nextBomb = g.tick + Math.floor(((p.skill >= 2 ? 90 : 150) + 130 * g.rng()) * (1.3 - 0.5 * m.agg) * SEC);
      return true;
    }
    return false;
  }
  return false;
}
function planes(g, p, m, s) {
  if (!p.counts.airport || g.arena?.airOnly || g.tick < (p.nextAir ?? 0)) return false;
  p.nextAir = g.tick + Math.floor((p.skill >= 2 ? 35 : 50) * (0.7 + 0.6 * g.rng()) * SEC);
  if (p.troops < g.maxTroops(p) * 0.3 || g.incomingAttacks(p.id) > p.troops * 0.4) return false;
  if ((g.botPlanes + 1) * 10 > g.botBoats + 15) return false;
  const foe = p.warTarget && !g.isAllied(p.id, p.warTarget) ? p.warTarget : 0;
  if (!foe || !g.players[foe].alive) return false;
  const R = quad(SAM.range * g.scale), A = AIR.range * g.scale * 0.95;
  const ports = [], prizes = [], sams = [];
  for (const b of g.buildings.values()) {
    if (b.owner === p.id) {
      if (b.type === "airport") ports.push(b.cell);
    } else if (b.type === "sam" && !g.isAllied(p.id, b.owner)) sams.push(b.cell);
    else if (b.owner === foe && BUILDING[b.type].capturable) prizes.push(b.cell);
  }
  if (!ports.length) return false;
  for (let tries = 0; tries < 20; tries++) {
    const from = prizes.length && tries < 12 ? prizes[Math.floor(g.rng() * prizes.length)] : ports[Math.floor(g.rng() * ports.length)];
    const a = g.rng() * Math.PI * 2, d = (prizes.length && tries < 12 ? 8 * g.scale : A) * Math.sqrt(g.rng());
    const c = cellAt(g, from % g.W + Math.round(cos(a) * d), (from / g.W | 0) + Math.round(sin(a) * d));
    if (c < 0 || g.owner[c] !== foe || g.isRiver(c) || g.cellFlightBlocked(p.id, c)) continue;
    const base = g.airBase(p.id, c);
    if (typeof base === "string" || !g.airClear(base % g.W, base / g.W | 0, base % g.W + g.dX(c % g.W - base % g.W), c / g.W | 0)) continue;
    if (p.skill >= 1 && sams.some((q) => dist2(g, q, c) < R)) continue;
    if (g.launchPlane(p.id, c, Math.min(0.2, s.ratio)) === null) return true;
  }
  return false;
}
function navy(g, p, m) {
  if (!p.counts.port || !g.rules.warships) return false;
  const foe = p.warTarget && g.players[p.warTarget]?.alive ? p.warTarget : 0;
  const theirs = foe ? g.warshipsOf(foe) : 0;
  const want = Math.min(p.counts.port, foe ? Math.max(1 + p.skill, theirs) : m.sea > 0.7 || m.trade > 0.8 ? 1 + Math.floor(p.counts.port / 3) : 0);
  if (!want || g.warshipsOf(p.id) >= want || p.gold < WARSHIP.cost * (foe ? 2 : 3)) return false;
  for (const b of g.buildings.values()) if (b.type === "port" && b.owner === p.id && g.canLaunchWarship(p.id, b.cell) === null) return g.launchWarship(p.id, b.cell);
  return false;
}

// src/game/ai/sky.ts
var SKY_GAP = [24, 14, 9];
function skyFlights(g, p) {
  if (!p.counts.airport || g.tick < (p.nextAir ?? 0) || p.troops < g.maxTroops(p) * 0.3) return;
  p.nextAir = g.tick + SKY_GAP[Math.min(2, p.skill)] * SEC;
  for (const f of g.flags) if (f.player !== p.id) forwardAirport(g, p, f.cell);
  const fly = (c, ratio) => {
    const base = g.airBase(p.id, c);
    return typeof base !== "string" && !g.cellFlightBlocked(p.id, c) && g.launchPlane(p.id, c, ratio) === null;
  };
  const r = g.flagZone() + 4;
  for (const f of g.flags) if (f.player !== p.id) for (const [dx, dy] of [[1, 0], [-1, 0], [0, 1], [0, -1]]) {
    const x2 = f.cell % g.W + dx * r, y = Math.floor(f.cell / g.W) + dy * r, c = y * g.W + x2;
    if (x2 >= 0 && y >= 0 && x2 < g.W && y < g.H && g.owner[c] !== p.id && fly(c, 0.6)) return;
  }
  for (const t of g.towers) {
    if (t.owner === p.id || g.rng() < 0.4) continue;
    if (fly(t.y * g.W + Math.floor(g.W / 2) + (g.rng() < 0.5 ? -1 : 1) * (t.r + 3), 0.35)) return;
  }
  for (const free of [true, false]) for (let tries = 0; tries < 80; tries++) {
    const c = Math.floor(g.rng() * g.N);
    if (!g.isLand(c) || (free ? g.owner[c] !== 0 : !g.owner[c] || g.owner[c] === p.id || !g.players[g.owner[c]].isBot && g.tick < g.peaceUntil)) continue;
    if (fly(c, 0.3)) return;
  }
}
function forwardAirport(g, p, flag) {
  const dist = (c) => quad(c % g.W - flag % g.W) + quad(Math.floor(c / g.W) - Math.floor(flag / g.W));
  const reach = quad(AIR.range * g.scale);
  for (const b of g.buildings.values()) if (b.type === "airport" && b.owner === p.id && dist(b.cell) <= reach) return;
  if (p.gold < g.buildCost(p, "airport")) return;
  let best = -1, bd = reach;
  for (let c = 0; c < g.N; c += 7) if (g.owner[c] === p.id && dist(c) < bd && g.canBuild(p.id, c, "airport") === null) {
    bd = dist(c);
    best = c;
  }
  if (best >= 0) g.build(p.id, best, "airport");
}

// src/game/ai/index.ts
var MAX_THINKS = 6;
var MAX_CELLS = 15e3;
function aiThink(g, p) {
  const w = worldOf(g);
  if (w.thinks >= MAX_THINKS || w.cells >= MAX_CELLS) {
    p.nextThink = g.tick + 1;
    return;
  }
  w.thinks++;
  const s = skillOf(g, p), m = mindOf(g, p);
  p.nextThink = g.tick + Math.floor(s.think * (g.gentle ? 1.4 : 1) * (0.65 + 0.7 * g.rng()));
  if (g.rng() < s.idle) p.nextThink += Math.floor((3 + 4 * g.rng()) * SEC);
  neighbours(g, p, m, w);
  if (p.skill === 3) {
    tribe(g, p, m, s);
    return;
  }
  chores(g, p, m, s);
  if (!defend(g, p, m, s)) {
    if (p.border.size) advance(g, p, m, s);
    else if (p.troops > g.maxTroops(p) * 0.35) overseas(g, p, m, s, p.troops / g.maxTroops(p));
  }
}
function chores(g, p, m, s) {
  if (g.arena?.airOnly) skyFlights(g, p);
  if (bombs(g, p, m) || planes(g, p, m, s) || navy(g, p, m)) return;
  const dip = g.arena ? -1 : g.tick - m.dipAt, bld = g.tick - m.buildAt;
  if (dip >= 0 && dip > bld) diplomacy(g, p, m, s);
  else if (bld >= 0) build3(g, p, m, s);
}
function tribe(g, p, m, s) {
  if (p.troops < g.maxTroops(p) * s.grow) return;
  if (m.nb.has(0)) {
    const c = frontCell(g, p, m, 0, 0);
    if (c >= 0) g.orderAttack(p.id, c, s.ratio);
    return;
  }
  if (g.boatsOf(p.id) < g.maxBoats(p)) {
    const c = riverCrossing(g, p, () => -1);
    if (c >= 0 && g.orderAttack(p.id, c, s.ratio) !== "none") return;
  }
  let best = 0, bv = 0;
  for (const [o, e] of m.nb) {
    const q = g.players[o];
    if (!o || !q.alive || g.isAllied(p.id, o) || !q.isBot && g.tick < g.peaceUntil) continue;
    const v = e[0] * p.troops / Math.max(1, q.troops) * (q.skill === 3 ? 2 : 1);
    if (p.troops > q.troops * s.need && v > bv) {
      bv = v;
      best = o;
    }
  }
  if (best) {
    const c = frontCell(g, p, m, best, 0);
    if (c >= 0) g.orderAttack(p.id, c, s.ratio);
  }
}

// src/server/partie.ts
var TICK_MS = 100;
var GNADE = 1e4;
var DUELL_WEG = 12e4;
var PAUSE_MAX = 5 * 6e4;
var SICHERN_ALLE = 2e4;
var ORDNER = import_node_path4.default.join(DATEN, "partien");
var stufe = (l) => l.settings.skill === 0.5 ? 1 : l.settings.skill;
function startGame(l) {
  const s = l.settings, teams = teamListe(l), sz = l.szenario, plaetze = sz ? szenarioPlaetze(sz, l.members.map((m) => m.reich)) : null;
  const opts = {
    seed: Math.random() * 2 ** 31 | 0,
    bots: sz ? sz.reiche.length - l.members.length : teams ? 0 : s.bots,
    botSkill: stufe(l),
    humanName: null,
    humans: l.members.map((m) => m.name),
    mp: true,
    taxCap: true,
    victoryShare: s.victory,
    scale: 1,
    map: s.map,
    fillGaps: s.spread === "fill",
    directed: s.spread === "fill",
    farben: vergibFarben(l.members.map((m) => m.farbe ?? zufallsFarbe(Math.random))),
    ...s.skill === 0.5 ? { mild: true } : {},
    ...Object.keys(s.regeln).length ? { rules: { ...s.regeln } } : {},
    ...teams ? { teamListe: teams } : {},
    ...sz && plaetze ? { szenario: sz, plaetze, tribes: sz.staemme } : {},
    ...hasRelief(s.map) ? { relief: true } : {}
  };
  l.members.forEach((m, i2) => {
    m.pid = i2 + 1;
    m.ready = false;
    m.bereit = false;
    m.bot = false;
    m.aufgegeben = false;
  });
  l.game = Game.load(new Game(opts).save());
  l.match = (0, import_node_crypto.randomUUID)();
  l.frame = 0;
  l.queue = [];
  l.overAt = 0;
  l.startAt = 0;
  l.ergebnis = null;
  l.revanche.clear();
  l.wartet = 0;
  l.pause = { an: false, bis: 0, stimmen: /* @__PURE__ */ new Set() };
  l.spawnDeadline = Date.now() + 6e4;
  l.gesichert = 0;
  l.frisch.clear();
  schickeStand(l, [...l.members.map((m) => m.ws), ...l.zuschauer.map((z) => z.ws)], "start");
  takte(l);
  log(`Lobby ${l.code}: Partie gestartet (${opts.humans.join(", ")}; ${s.map}, ${sz ? "eigenes Szenario" : teams ? `Teams zu ${s.teams}` : `${opts.bots} Rivalen`}).`);
  broadcastLobby(l);
}
function takte(l) {
  l.timer = setInterval(() => {
    try {
      tickLobby(l);
    } catch (e) {
      logFehler(`Partie ${l.code} abgebrochen`, e);
      anAlle(l, { t: "error", code: "match_error" });
      endGame(l);
    }
  }, TICK_MS);
}
function schickeStand(l, an, art) {
  const snap = l.game.save();
  for (const ws of an) {
    if (!ws) continue;
    const m = l.members.find((x2) => x2.ws === ws);
    send(ws, { t: art, snap, n: l.frame, you: m && !m.aufgegeben ? m.pid : 0, settings: l.settings, spawnDeadline: l.spawnDeadline, match: l.match });
    if (m?.aufgegeben) send(ws, { t: "aufgegeben", pid: m.pid });
  }
}
function verteile(l) {
  if (!l.frisch.size) return;
  schickeStand(l, [...l.frisch], "snap");
  l.frisch.clear();
  l.queue = [[0, "abgleich", []], ...l.queue.filter((c) => c[1] !== "abgleich")];
  if (l.pause.an) anAlle(l, pauseStand(l));
  if (l.ergebnis) anAlle(l, { t: "ende", ...l.ergebnis });
}
function tickLobby(l) {
  const g = l.game, jetzt = Date.now();
  if (!g) return;
  const da = l.members.filter((m) => m.ws);
  if (l.wartet) {
    if (da.length === l.members.length || da.length && jetzt - l.wartet > 12e3) l.wartet = 0;
    else if (jetzt - l.wartet > 5 * 6e4) {
      endGame(l);
      return;
    } else {
      verteile(l);
      return;
    }
  }
  verteile(l);
  if (!da.length && !l.emptySince) l.emptySince = jetzt;
  if (da.length) l.emptySince = 0;
  if (l.overAt && jetzt - l.overAt > 9e4 || l.emptySince && jetzt - l.emptySince > 12e4) {
    endGame(l);
    return;
  }
  if (l.pause.an) {
    if (jetzt < l.pause.bis && da.length) return;
    beendePause(l);
  }
  if (g.phase === "spawn") {
    if (da.length > 0 && da.every((m) => m.ready && g.players[m.pid]?.spawned) || jetzt > l.spawnDeadline) {
      for (const m of l.members) if (!g.players[m.pid]?.spawned) l.queue.push([0, "autoSpawn", [m.pid]]);
      for (const m of l.members) if (!m.ws && !m.bot) uebernimmt(l, m, true);
      l.queue.push([0, "startPlay", []]);
    }
  } else if (g.phase === "play") {
    for (const m of l.members) if (m.weg && !m.bot && jetzt - m.weg > GNADE) {
      uebernimmt(l, m, true);
      log(`Lobby ${l.code}: Bot \xFCbernimmt f\xFCr ${m.name}.`);
    }
    if (istDuell(l)) {
      const fehlt = l.members.find((m) => m.aufgegeben) ?? l.members.find((m) => m.weg && jetzt - m.weg > DUELL_WEG), gegner = l.members.find((m) => m !== fehlt);
      if (fehlt && gegner && (fehlt.aufgegeben || gegner.ws)) l.queue.push([0, "entscheide", [gegner.pid]]);
    }
  }
  const cmds = l.queue.splice(0);
  for (const c of cmds) applyCommand(g, c);
  g.step(aiThink);
  g.takeDirty();
  g.takeEvents();
  l.frame++;
  anAlle(l, { t: "f", n: l.frame, c: cmds });
  if (l.frame % 50 === 0) anAlle(l, { t: "h", n: l.frame, h: hashGame(g) });
  if (g.phase === "over" && !l.overAt) {
    l.overAt = jetzt;
    werte(l);
  }
  if (g.phase !== "over" && jetzt - l.gesichert > SICHERN_ALLE) sichere(l);
}
var istDuell = (l) => l.settings.mode === "duel" || arena(l.settings.map);
function uebernimmt(l, m, bot) {
  if (m.bot === bot) return;
  m.bot = bot;
  l.queue.push([0, "setControlled", [m.pid, bot, bot ? stufe(l) : 0]]);
}
function befehl(l, m, name, args2) {
  const g = l.game;
  if (!g || m.aufgegeben || l.wartet || l.pause.an) return;
  const a = pruefeBefehl(g, m.pid, name, args2);
  if (a) l.queue.push([m.pid, name, a]);
}
function gibAuf(l, m) {
  const g = l.game;
  if (!g || g.phase === "over" || m.aufgegeben || !g.players[m.pid]?.alive) return;
  m.aufgegeben = true;
  log(`Lobby ${l.code}: ${m.name} gibt auf.`);
  if (istDuell(l)) {
    if (l.pause.an || l.pause.stimmen.size) beendePause(l);
  } else {
    l.pause.stimmen.delete(m.name);
    uebernimmt(l, m, true);
  }
  anAlle(l, { t: "aufgegeben", pid: m.pid });
  broadcastLobby(l);
}
function werte(l) {
  const g = l.game, land = g.totalLand || 1;
  const players = l.members.map((m) => ({ name: m.name, won: !m.aufgegeben && !m.bot && g.hasWon(m.pid), share: Math.round((g.players[m.pid]?.territory ?? 0) / land * 1e3) / 10, ...m.aufgegeben ? { aufgegeben: true } : {} }));
  const grund2 = l.szenario ? "szenario" : Object.keys(l.settings.regeln).length ? "regeln" : l.members.length < 2 ? "allein" : g.tick <= 600 ? "kurz" : istDuell(l) && !players.some((p) => p.won) ? "ohne_sieger" : void 0;
  l.ergebnis = { map: l.settings.map, duel: l.settings.mode === "duel", seconds: Math.round(g.tick / 10), players, gemeldet: true, wertung: grund2 ? "ungewertet" : "vorgemerkt", ...grund2 ? { grund: grund2 } : {} };
  if (!grund2) meldeErgebnis(l.match, l.ergebnis);
  anAlle(l, { t: "ende", ...l.ergebnis });
  vergiss(l);
  log(`Lobby ${l.code}: entschieden, Sieg: ${players.filter((p) => p.won).map((p) => p.name).join(", ") || "ein Bot"}${grund2 ? ` (ungewertet: ${grund2})` : ""}.`);
}
beiBestaetigung((id, punkte) => {
  for (const l of lobbies.values()) if (l.match === id && l.ergebnis) {
    l.ergebnis.wertung = "bestaetigt";
    if (punkte) l.ergebnis.punkte = punkte;
    anAlle(l, { t: "ende", ...l.ergebnis });
  }
});
function endGame(l) {
  if (l.timer) clearInterval(l.timer);
  l.timer = null;
  l.game = null;
  l.frisch.clear();
  l.wartet = 0;
  l.overAt = 0;
  l.emptySince = 0;
  l.revanche.clear();
  vergiss(l);
  l.members = l.members.filter((m) => m.ws);
  for (const m of l.members) {
    m.pid = 0;
    m.ready = false;
    m.bereit = false;
    m.bot = false;
    m.aufgegeben = false;
    m.weg = 0;
  }
  log(`Lobby ${l.code}: Partie beendet.`);
  if (!l.members.length) {
    loeseAuf(l);
    return;
  }
  if (!l.members.some((m) => m.name === l.host)) l.host = l.members[0].name;
  broadcastLobby(l);
}
function revanche(l, m) {
  if (!l.game || !l.overAt) return;
  l.revanche.add(m.name);
  const da = l.members.filter((x2) => x2.ws);
  if (da.length > 1 && da.every((x2) => l.revanche.has(x2.name))) {
    endGame(l);
    if (!istDuell(l) || l.members.length === 2) startGame(l);
  } else broadcastLobby(l);
}
function pauseStand(l) {
  return { t: "pause", an: l.pause.an, bis: l.pause.bis, stimmen: [...l.pause.stimmen], noetig: l.members.filter((m) => m.ws && !m.aufgegeben).length };
}
function beendePause(l) {
  const jetzt = Date.now();
  if (l.pause.an) {
    for (const m of l.members) if (m.weg) m.weg = jetzt;
  }
  l.pause = { an: false, bis: 0, stimmen: /* @__PURE__ */ new Set() };
  anAlle(l, pauseStand(l));
}
function pause(l, m, an) {
  if (!l.game || l.game.phase !== "play" || l.settings.offen || l.schnell || m.aufgegeben) return;
  if (!an) {
    beendePause(l);
    return;
  }
  {
    l.pause.stimmen.add(m.name);
    if (l.members.every((x2) => !x2.ws || x2.aufgegeben || l.pause.stimmen.has(x2.name))) l.pause = { an: true, bis: Date.now() + PAUSE_MAX, stimmen: /* @__PURE__ */ new Set() };
  }
  anAlle(l, pauseStand(l));
}
var datei = (l) => import_node_path4.default.join(ORDNER, `${l.code}.json.gz`);
function sichere(l, sofort = false) {
  if (!l.game || l.overAt) return;
  l.gesichert = Date.now();
  const nr = ++l.sicherungNr, match = l.match;
  const s = JSON.stringify({
    v: PROTOCOL_VERSION,
    at: Date.now(),
    code: l.code,
    host: l.host,
    settings: l.settings,
    szenario: l.szenario,
    reiche: l.reiche,
    schnell: l.schnell,
    match: l.match,
    frame: l.frame,
    queue: l.queue,
    restSpawn: Math.max(0, l.spawnDeadline - Date.now()),
    members: l.members.map((m) => ({ name: m.name, pid: m.pid, team: m.team, reich: m.reich, farbe: m.farbe, ready: m.ready, bot: m.bot, aufgegeben: m.aufgegeben })),
    snap: l.game.save()
  });
  if (sofort) {
    l.geschriebenNr = nr;
    schreibe(datei(l), import_node_zlib.default.gzipSync(s, { level: 1 }));
    return;
  }
  import_node_zlib.default.gzip(s, { level: 1 }, (e, b) => {
    if (!e && l.game && !l.overAt && l.match === match && nr > l.geschriebenNr && lobbies.get(l.code) === l) try {
      l.geschriebenNr = nr;
      schreibe(datei(l), b);
    } catch (f) {
      logFehler("Sicherung", f);
    }
  });
}
var vergiss = (l) => {
  if (!nurImSpeicher(l.match)) import_node_fs4.default.rmSync(datei(l), { force: true });
};
function stelleWiederHer(neu) {
  let n = 0;
  for (const f of import_node_fs4.default.existsSync(ORDNER) ? import_node_fs4.default.readdirSync(ORDNER) : []) {
    const p = import_node_path4.default.join(ORDNER, f);
    if (!f.endsWith(".json.gz")) continue;
    try {
      const s = JSON.parse(import_node_zlib.default.gunzipSync(import_node_fs4.default.readFileSync(p)).toString());
      if (Date.now() - s.at > 15 * 6e4) {
        import_node_fs4.default.rmSync(p, { force: true });
        continue;
      }
      if (s.v !== PROTOCOL_VERSION) continue;
      if (wartetErgebnis(s.match)) {
        import_node_fs4.default.rmSync(p, { force: true });
        continue;
      }
      const g = Game.load(s.snap), l = neu(s.code, s.host), t = Date.now();
      Object.assign(l, { settings: s.settings, szenario: s.szenario, reiche: s.reiche, schnell: s.schnell, match: s.match, frame: s.frame, queue: s.queue, spawnDeadline: t + s.restSpawn, game: g, wartet: t });
      l.members = s.members.map((m) => ({ ws: null, cmdTimes: [], bereit: false, weg: t, ...m }));
      l.queue.unshift([0, "abgleich", []]);
      takte(l);
      n++;
    } catch (e) {
      logFehler(`Partie ${f} nicht wiederhergestellt, sie liegt als ${f}.kaputt daneben`, e);
      try {
        import_node_fs4.default.renameSync(p, p + ".kaputt");
      } catch {
      }
    }
  }
  return n;
}

// src/server/lobby.ts
var MAX_ZUSCHAUER = 30;
var SCHNELL_WARTEN = 3e4;
var SCHNELL_KARTEN = ["europe", "world", "africa", "asia", "namerica", "samerica"];
function newCode() {
  const A = "ABCDEFGHJKLMNPQRSTUVWXYZ";
  for (; ; ) {
    let c = "";
    for (let i2 = 0; i2 < 4; i2++) c += A[Math.floor(Math.random() * A.length)];
    if (!lobbies.has(c)) return c;
  }
}
function neueLobby(code, host) {
  const l = {
    code,
    host,
    members: [],
    zuschauer: [],
    settings: { ...DEFAULT_SETTINGS },
    szenario: null,
    reiche: [],
    schnell: false,
    startAt: 0,
    rauswurf: /* @__PURE__ */ new Set(),
    match: "",
    game: null,
    frame: 0,
    queue: [],
    timer: null,
    frisch: /* @__PURE__ */ new Set(),
    spawnDeadline: 0,
    overAt: 0,
    emptySince: 0,
    pause: { an: false, bis: 0, stimmen: /* @__PURE__ */ new Set() },
    wartet: 0,
    revanche: /* @__PURE__ */ new Set(),
    ergebnis: null,
    chat: [],
    invites: /* @__PURE__ */ new Map(),
    gesichert: 0,
    sicherungNr: 0,
    geschriebenNr: 0
  };
  lobbies.set(code, l);
  return l;
}
var maxMembers = (l) => istDuell(l) ? 2 : Math.min(MAX_HUMANS, BETRIEB.maxMenschen, l.settings.teams ? l.settings.teams * 2 : MAX_HUMANS, l.szenario ? l.reiche.length : orte(l.settings.map));
function lobbyState(l) {
  return {
    t: "lobby",
    code: l.code,
    host: l.host,
    settings: l.settings,
    running: !!l.game,
    max: maxMembers(l),
    schnell: l.schnell,
    startIn: l.startAt ? Math.max(0, l.startAt - Date.now()) : 0,
    szenario: l.szenario ? { name: l.szenario.name, staemme: l.szenario.staemme, reiche: l.reiche.map((nr) => ({ nr, name: l.szenario.reiche[nr - 1].name, farbe: l.szenario.reiche[nr - 1].farbe })) } : null,
    invited: [...l.invites.values()].map((i2) => i2.name),
    zuschauer: l.zuschauer.map((z) => z.name),
    revanche: [...l.revanche],
    members: l.members.map((m) => ({ name: m.name, online: !!m.ws, pid: m.pid, bereit: m.bereit, team: m.team, reich: m.reich, ...m.aufgegeben ? { aufgegeben: true } : {} }))
  };
}
function broadcastLobby(l) {
  anAlle(l, lobbyState(l));
}
function setzeEinstellungen(l, roh) {
  const s = pruefeEinstellungen(roh, l.settings, orte, arena);
  s.chat &&= BETRIEB.chat;
  s.zuschauer &&= BETRIEB.zuschauer;
  s.offen &&= BETRIEB.offeneLobbys;
  const alt = l.settings;
  l.settings = s;
  if (l.members.length > maxMembers(l)) l.settings = { ...alt, offen: s.offen, chat: s.chat, zuschauer: s.zuschauer };
  if (l.szenario && l.settings.map !== l.szenario.karte) entferneSzenario(l);
  if (l.szenario) Object.assign(l.settings, ausSzenario(l.szenario));
  if (l.settings.teams !== alt.teams) for (const m of l.members) m.team = 0;
  verteileTeams(l);
}
function begrenze(l, c) {
  const darf = (w) => c.sonder?.[w] ?? !c.frei, teams = darf("teams"), regeln = darf("erweitert"), modi = darf("modi");
  if (l.schnell || !c.frei && !c.nur && teams && regeln && modi) return;
  const erlaubt2 = c.nur ?? c.frei, karte = !erlaubt2 || erlaubt2.includes(l.settings.map) ? l.settings.map : erlaubt2.find((k) => orte(k) > 0) ?? l.settings.map;
  setzeEinstellungen(l, { ...l.settings, map: karte, teams: teams ? l.settings.teams : 0, regeln: regeln ? l.settings.regeln : {}, spread: modi ? l.settings.spread : "free" });
}
var gesperrteKarte = (c, l) => !!c.nur && !c.nur.includes(l.settings.map);
var ausSzenario = (sz) => ({ map: sz.karte, victory: sz.sieg, regeln: sz.regeln, teams: 0 });
function entferneSzenario(l) {
  l.szenario = null;
  l.reiche = [];
  for (const m of l.members) m.reich = 0;
}
function setzeSzenario2(l, roh) {
  if (roh === null) {
    entferneSzenario(l);
    l.settings = { ...l.settings, regeln: {} };
    broadcastLobby(l);
    return;
  }
  if (l.settings.mode === "duel") return "szenario";
  let sz;
  try {
    sz = pruefeSzenario(roh);
  } catch {
    return "szenario";
  }
  const reiche = spielbareReiche(sz);
  if (!orte(sz.karte) || arena(sz.karte) || !istSpielbar(sz)) return "szenario";
  if (reiche.length < l.members.length) return "szenario_klein";
  const gut = (t) => pruefeNachricht(t).art === "ok";
  if (!gut(sz.name)) sz.name = "Szenario";
  sz.reiche.forEach((r, i2) => {
    if (!gut(r.name)) r.name = `Reich ${i2 + 1}`;
  });
  sz.text = "";
  sz.von = "";
  l.szenario = sz;
  l.reiche = reiche;
  l.settings = { ...l.settings, ...ausSzenario(sz) };
  for (const m of l.members) {
    m.reich = 0;
    m.team = 0;
    m.bereit = false;
  }
  broadcastLobby(l);
}
function waehleReich(l, m, nr) {
  if (!l.szenario || nr && (!l.reiche.includes(nr) || l.members.some((x2) => x2 !== m && x2.reich === nr))) return;
  m.reich = nr;
  broadcastLobby(l);
}
function verteileTeams(l) {
  if (!l.settings.teams) {
    for (const m of l.members) m.team = 0;
    return;
  }
  for (const m of l.members) if (!m.team) {
    const n = (t) => l.members.filter((x2) => x2.team === t).length;
    m.team = n(1) <= n(2) ? 1 : 2;
  }
}
function setzeTeam(l, name, team) {
  const m = l.members.find((x2) => x2.name === name);
  if (!m || !l.settings.teams || team !== 1 && team !== 2 || m.team === team || l.members.filter((x2) => x2.team === team).length >= l.settings.teams) return;
  m.team = team;
  m.bereit = false;
  broadcastLobby(l);
}
function teamListe(l) {
  const n = l.settings.teams;
  if (!n) return null;
  const liste2 = l.members.map((m) => m.team), frei = (t) => n - liste2.filter((x2) => x2 === t).length;
  for (let a = frei(1), b = frei(2); a > 0 || b > 0; ) {
    if (a > 0) {
      liste2.push(1);
      a--;
    }
    if (b > 0) {
      liste2.push(2);
      b--;
    }
  }
  return liste2;
}
var member = (l, c) => l?.members.find((m) => m.name === c.name && m.ws === c.ws);
var neuesMitglied = (c) => ({ name: c.name, ws: c.ws, pid: 0, ready: false, bereit: false, reich: 0, team: 0, farbe: c.farbe, cmdTimes: [], weg: 0, bot: false, aufgegeben: false });
function createLobby(c, settings, art = {}) {
  verlasse(c);
  const l = neueLobby(newCode(), c.name);
  l.settings.mode = art.mode ?? "lobby";
  setzeEinstellungen(l, { ...settings && typeof settings === "object" ? settings : {}, ...art });
  begrenze(l, c);
  l.members.push(neuesMitglied(c));
  verteileTeams(l);
  c.lobby = l.code;
  log(`Lobby ${l.code} erstellt von ${c.name}.`);
  return l;
}
function tritBei(c, l) {
  const alt = l.members.find((m) => m.name === c.name);
  if (alt) {
    zurueck(c, l, alt);
    return;
  }
  if (l.rauswurf.has(c.name.toLowerCase())) return "kicked";
  if (l.game) return "running";
  if (l.members.length >= maxMembers(l)) return "full";
  if (gesperrteKarte(c, l)) return "admin_karte";
  verlasse(c);
  dropInvites(l, c.name.toLowerCase());
  l.members.push(neuesMitglied(c));
  verteileTeams(l);
  c.lobby = l.code;
  broadcastLobby(l);
}
function zurueck(c, l, m) {
  if (c.lobby && c.lobby !== l.code) verlasse(c);
  if (m.ws && m.ws !== c.ws) l.frisch.delete(m.ws);
  m.ws = c.ws;
  m.weg = 0;
  c.lobby = l.code;
  if (l.game) {
    l.frisch.add(c.ws);
    if (!m.aufgegeben) uebernimmt(l, m, false);
    log(`Lobby ${l.code}: ${m.name} ist zur\xFCck.`);
  }
  broadcastLobby(l);
}
function rejoin(c) {
  for (const l of lobbies.values()) {
    const m = l.members.find((x2) => x2.name === c.name);
    if (m && l.game && m.ws !== c.ws) {
      zurueck(c, l, m);
      return true;
    }
  }
  return false;
}
function schaueZu(c, l) {
  if (l.members.some((m) => m.name === c.name)) return tritBei(c, l);
  if (!l.settings.zuschauer || !BETRIEB.zuschauer || l.rauswurf.has(c.name.toLowerCase())) return "no_watch";
  if (l.zuschauer.length >= MAX_ZUSCHAUER) return "full";
  verlasse(c);
  l.zuschauer.push({ name: c.name, ws: c.ws });
  c.lobby = l.code;
  if (l.game) l.frisch.add(c.ws);
  broadcastLobby(l);
}
function verlasse(c, getrennt = false) {
  const l = c.lobby ? lobbies.get(c.lobby) : void 0;
  c.lobby = null;
  if (!l) return;
  l.frisch.delete(c.ws);
  const z = l.zuschauer.findIndex((x2) => x2.ws === c.ws);
  if (z >= 0) {
    l.zuschauer.splice(z, 1);
    broadcastLobby(l);
    return;
  }
  const m = l.members.find((x2) => x2.name === c.name);
  if (!m || m.ws !== c.ws) return;
  m.ws = null;
  l.pause.stimmen.delete(m.name);
  l.revanche.delete(m.name);
  if (l.game) {
    m.weg = Date.now();
    if (!getrennt && l.game.phase === "play") uebernimmt(l, m, true);
    log(`Lobby ${l.code}: ${m.name} hat die Partie verlassen${getrennt ? " (Verbindung weg)" : " (Bot \xFCbernimmt)"}.`);
  } else {
    l.members = l.members.filter((x2) => x2 !== m);
    if (!l.members.length) {
      loeseAuf(l);
      return;
    }
    if (l.host === m.name) {
      dropInvites(l);
      l.host = l.members[0].name;
    }
  }
  broadcastLobby(l);
}
function loeseAuf(l) {
  dropInvites(l);
  for (const z of l.zuschauer) {
    send(z.ws, { t: "left" });
    const c = clients.get(z.ws);
    if (c) c.lobby = null;
  }
  lobbies.delete(l.code);
  log(`Lobby ${l.code} aufgel\xF6st.`);
}
function wirfRaus(l, name) {
  const z = l.zuschauer.find((x2) => x2.name === name), m = l.members.find((x2) => x2.name === name), ws = z?.ws ?? m?.ws;
  if (!ws || m && l.game || name === l.host) return;
  l.rauswurf.add(name.toLowerCase());
  const c = clients.get(ws);
  if (c) verlasse(c);
  send(ws, { t: "left" });
  send(ws, { t: "error", code: "kicked" });
}
function liste() {
  const l = [...lobbies.values()].filter((x2) => x2.settings.offen && x2.members.some((m) => m.ws));
  l.sort((a, b) => +!!a.game - +!!b.game || b.members.length - a.members.length);
  return l.slice(0, 60).map((x2) => ({ code: x2.code, host: x2.host, settings: x2.settings, spieler: x2.members.length, max: maxMembers(x2), laeuft: !!x2.game, schnell: x2.schnell, zuschauer: x2.settings.zuschauer }));
}
function schnellesSpiel(c, duell) {
  const frei = [...lobbies.values()].filter((l2) => l2.schnell && !l2.game && l2.settings.mode === "duel" === duell && l2.members.length < maxMembers(l2) && !l2.members.some((m) => m.name === c.name) && !gesperrteKarte(c, l2)).sort((a, b) => b.members.length - a.members.length)[0];
  if (frei && !tritBei(c, frei)) {
    pruefeSchnell(frei);
    broadcastLobby(frei);
    return;
  }
  const karten = SCHNELL_KARTEN.filter((k) => !c.nur || c.nur.includes(k));
  if (!karten.length) {
    send(c.ws, { t: "error", code: "admin_karte" });
    return;
  }
  const l = createLobby(c, { map: karten[Math.floor(Math.random() * karten.length)], bots: 24, victory: 0.7 }, duell ? { mode: "duel" } : { offen: true });
  l.schnell = true;
  broadcastLobby(l);
}
function pruefeSchnell(l) {
  if (!l.schnell || l.game) return;
  if (l.members.length < 2) {
    if (l.startAt) {
      l.startAt = 0;
      broadcastLobby(l);
    }
    return;
  }
  const alt = l.startAt, voll = l.members.length >= maxMembers(l) || l.members.every((m) => m.bereit);
  if (!l.startAt) l.startAt = Date.now() + SCHNELL_WARTEN;
  if (voll) l.startAt = Math.min(l.startAt, Date.now() + 3e3);
  if (Date.now() >= l.startAt) {
    if (darfStarten()) startGame(l);
    else l.startAt = Date.now() + 5e3;
  } else if (alt !== l.startAt) broadcastLobby(l);
}
var darfStarten = () => laufende() < BETRIEB.maxPartien;
function socketsOf(name) {
  const key = name.toLowerCase();
  return [...clients.values()].filter((c) => c.name?.toLowerCase() === key).map((c) => c.ws);
}
function inviteMsg(l) {
  return { t: "invite", from: l.host, code: l.code, settings: l.settings };
}
function ladeEin(l, to) {
  l.invites.set(to.toLowerCase(), { name: to, until: Date.now() + INVITE_MS });
  for (const other of socketsOf(to)) send(other, inviteMsg(l));
  broadcastLobby(l);
  log(`Lobby ${l.code}: ${l.host} l\xE4dt ${to} ein.`);
}
function dropInvites(l, only) {
  for (const [key, inv] of [...l.invites]) {
    if (only !== void 0 && key !== only) continue;
    l.invites.delete(key);
    for (const ws of socketsOf(inv.name)) send(ws, { t: "invite_gone", code: l.code });
  }
}
function pflege() {
  for (const l of [...lobbies.values()]) {
    let weg = false;
    for (const [key, inv] of l.invites) if (inv.until <= Date.now()) {
      dropInvites(l, key);
      weg = true;
    }
    if (weg) broadcastLobby(l);
    pruefeSchnell(l);
  }
}

// src/server/kauf.ts
var STEAM_KENNUNG = "frangor";
async function steamKauf(token, ticket) {
  const s = konfig.steam;
  if (!s?.appid || !s.schluessel || !konfig.schluessel) return "kauf_aus";
  if (!/^[0-9a-f]{20,8000}$/i.test(ticket)) return "kauf_ungueltig";
  let a;
  try {
    const q = new URLSearchParams({ key: s.schluessel, appid: String(s.appid), ticket, identity: STEAM_KENNUNG });
    const r = await fetch(`${process.env.FRANGOR_STEAM_URL || "https://partner.steam-api.com"}/ISteamUserAuth/AuthenticateUserTicket/v1/?${q}`, { signal: AbortSignal.timeout(12e3) });
    if (!r.ok) {
      logFehler("Steam", `Antwort ${r.status}`);
      return "kauf_spaeter";
    }
    a = await r.json();
  } catch (e) {
    logFehler("Steam nicht erreichbar", e.name);
    return "kauf_spaeter";
  }
  const p = a.response?.params;
  if (p?.result !== "OK" || !/^\d{10,20}$/.test(p.steamid ?? "")) return "kauf_ungueltig";
  if (p.ownersteamid && p.ownersteamid !== "0" && p.ownersteamid !== p.steamid) return "kauf_geliehen";
  try {
    await rpc("fr_srv_kauf", { p_key: konfig.schluessel, p_token: token, p_quelle: "steam", p_beleg: p.steamid });
  } catch (e) {
    if (e.message === "schon_verbunden") return "kauf_schon_verbunden";
    logFehler("Kauf nicht gespeichert", e);
    return "kauf_spaeter";
  }
  vergissSpieler();
  return null;
}

// src/server/clan.ts
var MERKEN = 15e3;
var eigen = (o, k) => Object.prototype.hasOwnProperty.call(o, k);
var srv = (fn, c, mehr = {}) => rpc(fn, { p_key: konfig.schluessel ?? "", p_token: c.token, ...mehr });
function grund(e) {
  if (e instanceof RpcFehler) {
    if (e.status === 404) return "clan_aus";
    if (e.message === "not_authenticated") return e.message;
  } else if (e instanceof Error && /^(nur_|clan_|kein_clan|schon_im_clan)/.test(e.message)) return e.message;
  logFehler("Clan", e);
  return "clan_stoerung";
}
async function clanVon(c, frisch = false) {
  if (frisch || !c.clan || Date.now() - (c.clanAt ?? 0) > MERKEN) {
    c.clan = await srv("fr_srv_clan", c);
    c.clanAt = Date.now();
  }
  return c.clan;
}
var nein2 = (c, grund2, mehr = {}) => send(c.ws, { t: "clan_nein", grund: grund2, ...mehr });
async function speichereClan(c, msg) {
  const k = msg.clan && typeof msg.clan === "object" ? msg.clan : {}, text2 = (v, n) => String(v ?? "").replace(/\s+/g, " ").trim().slice(0, n);
  const name = text2(k.name, 24), kuerzel = text2(k.kuerzel, 5).toUpperCase(), ueber = text2(k.text, 200);
  if (!/^[\p{L}\d][\p{L}\d .'_-]{1,22}[\p{L}\d.]$/u.test(name) || !/^[A-Z0-9]{2,5}$/.test(kuerzel)) {
    nein2(c, "clan_name");
    return;
  }
  if ([name, kuerzel, `${kuerzel} ${name}`].some((t) => pruefeNachricht(t).art !== "ok") || ueber && pruefeNachricht(ueber).art !== "ok") {
    nein2(c, "clan_unpassend");
    return;
  }
  try {
    await srv("fr_srv_clan_speichern", c, { p_neu: msg.neu === true, p_clan: { name, kuerzel, text: ueber, offen: k.offen === true } });
    c.clan = void 0;
    log(`Clan \u201E${name}\u201C ${msg.neu === true ? "gegr\xFCndet" : "ge\xE4ndert"} von ${c.name}.`);
    send(c.ws, { t: "clan_ok" });
  } catch (e) {
    nein2(c, grund(e));
  }
}
async function verteile2(c, art, text2) {
  const r = await srv("fr_srv_clan_chat", c, { p_art: art, p_text: text2 });
  const msg = { t: "clan_chat", zeile: { id: r.id, von: c.name, art, text: text2, at: r.at } };
  for (const n of r.an ?? []) for (const ws of socketsOf(n)) send(ws, msg);
}
async function clanChat(c, roh) {
  if (!BETRIEB.chat) {
    nein2(c, "aus");
    return;
  }
  const k = chatKonto(c.name), u = k.nachricht([...roh.slice(0, 1e3)].slice(0, CHAT_LAENGE).join(""), Date.now());
  if (u.art === "nein") {
    if (u.sperre) {
      log(`Chat: ${c.name} ist ${u.sperre} Minuten stumm (${u.grund}).`);
      meldeStumm(c.name, u.sperre, u.grund ?? "");
    }
    if (u.text || u.ablehnung) nein2(c, u.ablehnung ?? "spam", u.ablehnung === "stumm" || u.sperre ? { bis: k.stummBis } : {});
    return;
  }
  try {
    await verteile2(c, "text", u.text);
  } catch (e) {
    nein2(c, grund(e));
  }
}
async function fordere(c, msg) {
  const art = String(msg.art), karte = String(msg.map ?? "");
  if (!eigen(CLAN_ARTEN, art)) return;
  const jetzt = c.lobby ? lobbies.get(c.lobby) : void 0;
  if (jetzt?.game) {
    nein2(c, "clan_partie");
    return;
  }
  if (Date.now() - c.lastInvite < 3e3) {
    nein2(c, "schnell");
    return;
  }
  c.lastInvite = Date.now();
  let clan;
  try {
    clan = await clanVon(c, true);
  } catch (e) {
    nein2(c, grund(e));
    return;
  }
  if (clients.get(c.ws) !== c) return;
  if (!clan) {
    nein2(c, "kein_clan");
    return;
  }
  const a = CLAN_ARTEN[art];
  const map = orte(karte) > 0 && (art === "duell" || !arena(karte)) ? karte : "europe";
  const l = createLobby(c, { map, bots: art === "offen" ? 12 : 0, skill: 1, victory: 0.8, spread: msg.spread === "fill" ? "fill" : "free", regeln: {} }, { mode: a.mode, teams: a.teams, offen: false });
  if (gesperrteKarte(c, l)) {
    verlasse(c);
    send(c.ws, { t: "error", code: "admin_karte" });
    return;
  }
  l.clan = { id: clan.id, art };
  broadcastLobby(l);
  try {
    await verteile2(c, art, "");
  } catch (e) {
    logFehler("Clan-Hinweis", e);
  }
}
async function clanListe(c) {
  let clan;
  try {
    clan = await clanVon(c);
  } catch (e) {
    nein2(c, grund(e));
    return;
  }
  const liste2 = clan ? [...lobbies.values()].filter((l) => l.clan?.id === clan.id && l.members.length).map((l) => ({ code: l.code, host: l.host, art: l.clan.art, map: l.settings.map, spieler: l.members.map((m) => m.name), max: maxMembers(l), laeuft: !!l.game, zuschauer: l.settings.zuschauer })) : [];
  send(c.ws, { t: "clan_liste", liste: liste2 });
}

// src/server/verwaltung.ts
var import_node_http = __toESM(require("node:http"));
var import_node_crypto2 = require("node:crypto");

// src/server/verwaltung-seite.ts
var VERWALTUNG_HTML = String.raw`<!doctype html>
<html lang="de"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="robots" content="noindex">
<title>Frangor – Verwaltung</title>
<style>
:root{--papier:#f4ecd8;--karte:#fffaf0;--tinte:#2d2418;--grau:#75684f;--linie:#d9cba8;--rot:#a02c22;--gruen:#3f6b35}
@media(prefers-color-scheme:dark){:root{--papier:#1d1812;--karte:#292219;--tinte:#efe4cb;--grau:#ab9d80;--linie:#463b2a;--rot:#e07a6c;--gruen:#93c184}}
*{box-sizing:border-box}body{margin:0;background:var(--papier);color:var(--tinte);font:16px/1.5 Georgia,serif}main{max-width:960px;margin:0 auto;padding:16px}
h1{font-size:24px;margin:8px 0}h2{font-size:18px;margin:0 0 8px}section{background:var(--karte);border:1px solid var(--linie);border-radius:8px;padding:14px;margin:12px 0}
button,input,select{font:inherit;color:inherit;background:transparent;border:1px solid var(--grau);border-radius:6px;padding:8px 12px;min-height:44px}button{cursor:pointer}button:hover{background:var(--linie)}
button.rot{border-color:var(--rot);color:var(--rot)}label{display:block;margin:8px 0}label input[type=checkbox]{min-height:0;width:20px;height:20px;vertical-align:middle;margin-right:8px}
.reihe{display:flex;flex-wrap:wrap;gap:8px;align-items:center}.zahl{font-size:26px;display:block}.zahlen{display:grid;grid-template-columns:repeat(auto-fit,minmax(130px,1fr));gap:10px}.klein{color:var(--grau);font-size:14px}
.zeile{border-top:1px solid var(--linie);padding:8px 0;display:flex;flex-wrap:wrap;gap:8px;justify-content:space-between;align-items:center}pre{white-space:pre-wrap;overflow-wrap:anywhere;font:13px/1.4 monospace;margin:0;max-height:320px;overflow:auto}
[hidden]{display:none!important}.warn{color:var(--rot)}.gut{color:var(--gruen)}
</style></head><body><main>
<h1>Frangor – Verwaltung</h1><p id="meldung" class="warn" role="alert"></p>
<section id="an"><h2>Anmelden</h2><p class="klein">Mit deinem Frangor-Konto, wenn es ein Admin-Konto ist.</p><form class="reihe"><input name="n" placeholder="Benutzername" autocomplete="username" required aria-label="Benutzername"><input name="p" type="password" placeholder="Passwort" autocomplete="current-password" required aria-label="Passwort"><button>Anmelden</button></form></section>
<div id="alles" hidden>
<section><h2>Zustand</h2><div class="zahlen" id="zahlen"></div><p class="klein" id="version"></p><p class="klein" id="ergebnisse"></p><div class="reihe"><button id="neustart" class="rot">Neu starten</button><button id="ab">Abmelden</button></div><p class="klein">Beim Neustart werden laufende Partien gesichert und danach fortgesetzt. Die Spieler verbinden sich von selbst wieder.</p></section>
<section><h2>Lobbys und Partien</h2><div id="lobbys"></div></section>
<section><h2>Angemeldete Spieler</h2><div id="leute"></div></section>
<section><h2>Einstellungen</h2><form id="betrieb"></form></section>
<section><h2>Sperren und Meldungen</h2><form id="sperre" class="reihe"><input name="n" placeholder="Name" required aria-label="Name"><select name="art" aria-label="Art"><option value="mehrspieler">Mehrspieler sperren</option><option value="chat">Chat sperren</option></select><select name="m" aria-label="Dauer"><option value="60">1 Stunde</option><option value="1440">1 Tag</option><option value="10080">1 Woche</option><option value="43200">30 Tage</option><option value="5256000">dauerhaft</option><option value="0">Sperre aufheben</option></select><input name="g" placeholder="Grund" aria-label="Grund"><button>Ausführen</button></form><div id="bans"></div><div id="reports"></div></section>
<section><h2>Fehler</h2><pre id="fehler"></pre></section><section><h2>Protokoll</h2><pre id="verlauf"></pre></section>
</div></main>
<script>
const $=i=>document.getElementById(i),el=(t,x,...k)=>{const e=document.createElement(t);if(x!=null)e.textContent=x;e.append(...k);return e};let sitzung=null,uhr=0,gefuellt=false;
try{sitzung=sessionStorage.getItem('frangor-verwaltung')}catch{}
async function ruf(was,mehr){let r;try{r=await(await fetch('verwaltung/api',{method:'POST',body:JSON.stringify({was,sitzung,...mehr})})).json()}catch{r={fehler:'Der Server antwortet nicht.'}}
$('meldung').textContent=r.fehler||'';if(r.abgemeldet){sitzung=null;try{sessionStorage.removeItem('frangor-verwaltung')}catch{}zeig()}return r}
if(!location.pathname.endsWith('/verwaltung'))history.replaceState(0,'','/verwaltung');
const knopf=(t,f,rot)=>{const b=el('button',t);b.type='button';if(rot)b.className='rot';b.onclick=f;return b},zeile=(a,...b)=>{const z=el('div');z.className='zeile';z.append(el('span',a),...b);return z};
const FELDER={offen:'Mehrspieler ist an',chat:'Freier Chat',zuschauer:'Zuschauen erlaubt',offeneLobbys:'Liste offener Lobbys',schnell:'Schnelles Spiel',von:'Öffnet um (leer = immer)',bis:'Schließt um',maxSpieler:'Höchstens Spieler gleichzeitig',maxPartien:'Höchstens Partien gleichzeitig',maxMenschen:'Höchstens Spieler je Lobby',hinweis:'Hinweis an alle Spieler'};
function male(s){if(!s||!s.betrieb)return;
$('zahlen').replaceChildren(...[[s.spieler,'Spieler'],[s.partien,'Partien'],[s.lobbys.length,'Lobbys'],[s.speicher+' MB','Speicher'],[s.offen?'offen':'zu','Mehrspieler']].map(([a,b])=>{const d=el('div'),z=el('span',a);z.className='zahl';d.append(z,el('span',b));return d}));
$('version').textContent='Version '+s.version+', läuft seit '+new Date(s.seit).toLocaleString('de')+(s.adresse?', Adresse '+s.adresse:', noch ohne Adresse');
{const r=s.ergebnisse,zeit=t=>new Date(t).toLocaleString('de');$('ergebnisse').textContent='Ergebnisse: '+(r.offen?r.offen+' warten auf die Datenbank, das älteste seit '+zeit(r.aeltestes):'alle gemeldet')+(r.letzte?', zuletzt '+zeit(r.letzte):'')+(r.fehlerhaft?'. '+r.fehlerhaft+' von der Datenbank abgelehnt (Ordner ergebnisse/fehlerhaft)':'')+'.';$('ergebnisse').className=r.fehlerhaft||(r.offen&&Date.now()-r.aeltestes>36e5)?'warn':'klein'}
$('lobbys').replaceChildren(...(s.lobbys.length?s.lobbys.map(l=>zeile(l.code+' · '+l.karte+' · '+l.art+' · '+(l.laeuft?'läuft seit '+l.minuten+' min':'wartet')+' · '+l.spieler.join(', ')+(l.zuschauer?' · '+l.zuschauer+' Zuschauer':''),...(l.laeuft?[knopf('Beenden',()=>confirm('Partie '+l.code+' für alle beenden?')&&ruf('beenden',{code:l.code}).then(male),1)]:[]))):[el('p','Gerade keine.')]));
$('leute').replaceChildren(...(s.leute.length?s.leute.map(p=>zeile(p.name+(p.lobby?' · '+p.lobby:''),knopf('Trennen',()=>ruf('trennen',{name:p.name}).then(male)),knopf('Sperren …',()=>{$('sperre').n.value=p.name;$('sperre').scrollIntoView({behavior:'smooth'})}))):[el('p','Gerade niemand.')]));
$('fehler').textContent=s.fehler.join('\n')||'Keine.';$('verlauf').textContent=s.verlauf.join('\n');
if(!gefuellt){gefuellt=true;$('betrieb').replaceChildren(...Object.keys(FELDER).map(k=>{const i=el('input'),v=s.betrieb[k];i.name=k;const l=el('label');if(typeof v==='boolean'){i.type='checkbox';i.checked=v;l.append(i,FELDER[k])}else{i.value=v;i.type=typeof v==='number'?'number':k==='hinweis'?'text':'time';if(k==='hinweis')i.style.width='100%';l.append(FELDER[k]+' ',i)}return l}),el('button','Speichern'))}}
async function meldungen(){const r=await ruf('meldungen');if(!r.bans)return;$('bans').replaceChildren(...(r.fehlt?[el('p','Dafür muss supabase/08 ausgeführt sein.')]:r.bans.map(b=>zeile(b.username+' · '+(b.art==='chat'?'Chat':'Mehrspieler')+' bis '+new Date(b.bis).toLocaleString('de')+(b.grund?' · '+b.grund:''),knopf('Aufheben',()=>ruf('sperren',{name:b.username,art:b.art,minuten:0}).then(meldungen))))));
$('reports').replaceChildren(...r.reports.map(x=>{const d=el('details'),p=el('pre',x.zeilen.map(z=>z.n+': '+z.t).join('\n'));d.append(el('summary',(x.von||'?')+' meldet '+x.ueber+', '+new Date(x.at).toLocaleString('de')),p,knopf('Erledigt',()=>ruf('erledigt',{id:x.id}).then(meldungen)));return d}))}
function zeig(){$('an').hidden=!!sitzung;$('alles').hidden=!sitzung;clearInterval(uhr);if(sitzung){const r=()=>document.hidden||ruf('zustand').then(male);r();meldungen();uhr=setInterval(r,4000)}}
$('an').querySelector('form').onsubmit=async e=>{e.preventDefault();const f=e.target,r=await ruf('anmelden',{name:f.n.value,pass:f.p.value});f.p.value='';if(r.sitzung){sitzung=r.sitzung;try{sessionStorage.setItem('frangor-verwaltung',sitzung)}catch{}zeig()}};
$('betrieb').onsubmit=e=>{e.preventDefault();const b={};for(const i of e.target.elements)if(i.name)b[i.name]=i.type==='checkbox'?i.checked:i.type==='number'?+i.value:i.value;ruf('betrieb',{betrieb:b}).then(s=>{gefuellt=false;male(s)})};
$('sperre').onsubmit=e=>{e.preventDefault();const f=e.target;ruf('sperren',{name:f.n.value,art:f.art.value,minuten:+f.m.value,grund:f.g.value}).then(r=>{if(r.ok){f.reset();meldungen()}})};
$('neustart').onclick=()=>confirm('Server neu starten?')&&ruf('neustart').then(()=>{$('meldung').textContent='Startet neu …'});$('ab').onclick=()=>ruf('abmelden');zeig();
</script></body></html>`;

// src/server/verwaltung.ts
var sitzungen = /* @__PURE__ */ new Map();
var versuche = /* @__PURE__ */ new Map();
var START = Date.now();
function zustand(st) {
  const m = process.memoryUsage();
  return {
    version: st.version,
    protokoll: PROTOCOL_VERSION,
    seit: START,
    speicher: Math.round(m.rss / 1048576),
    offen: geoeffnet(),
    spieler: angemeldete(),
    partien: laufende(),
    betrieb: BETRIEB,
    ergebnisse: ergebnisStand(),
    ...st.stand(),
    lobbys: [...lobbies.values()].map((l) => ({ code: l.code, host: l.host, karte: l.settings.map, art: l.settings.mode === "duel" ? "1 gegen 1" : l.settings.teams ? `${l.settings.teams} gegen ${l.settings.teams}` : "jeder f\xFCr sich", laeuft: !!l.game, minuten: Math.round(l.frame / 600), spieler: l.members.map((x2) => x2.name + (x2.ws ? "" : " (weg)")), zuschauer: l.zuschauer.length, offen: l.settings.offen })),
    leute: [...clients.values()].filter((c) => c.name).map((c) => ({ name: c.name, lobby: c.lobby, seit: c.seit })),
    fehler: fehlerliste.slice(-30).reverse(),
    verlauf: verlauf.slice(-120).reverse()
  };
}
async function api(st, ip, b) {
  const jetzt = Date.now();
  if (b.was === "anmelden") {
    const v = (versuche.get(ip) ?? []).filter((t) => jetzt - t < 6e5);
    v.push(jetzt);
    versuche.set(ip, v);
    if (v.length > 8) return { fehler: "Zu viele Versuche. Bitte in zehn Minuten noch einmal." };
    try {
      const t = (await rpc("fr_login", { p_user: String(b.name ?? ""), p_pass: String(b.pass ?? "") })).token, ich = await rpc("fr_whoami", { p_token: t });
      if (!ich.admin) {
        void rpc("fr_logout", { p_token: t }).catch(() => 0);
        return { fehler: "Dieses Konto darf die Verwaltung nicht \xF6ffnen." };
      }
      const s2 = (0, import_node_crypto2.randomBytes)(24).toString("hex");
      sitzungen.set(s2, { token: t, name: ich.username, bis: jetzt + 12 * 36e5 });
      log(`Verwaltung: ${ich.username} angemeldet.`);
      return { sitzung: s2, name: ich.username };
    } catch (e) {
      return { fehler: e.message === "bad_login" ? "Name oder Passwort stimmt nicht." : "Anmeldung gerade nicht m\xF6glich." };
    }
  }
  const s = sitzungen.get(String(b.sitzung ?? ""));
  if (!s || s.bis < jetzt) return { abgemeldet: true };
  if (b.was === "abmelden") {
    sitzungen.delete(String(b.sitzung));
    void rpc("fr_logout", { p_token: s.token }).catch(() => 0);
    return { abgemeldet: true };
  }
  return eingriff(st, s, b);
}
var steuerung = null;
async function ausDemSpiel(name, token, b) {
  const ich = await rpc("fr_whoami", { p_token: token }).catch(() => null);
  if (!ich?.admin) return { fehler: "Dieses Konto darf die Verwaltung nicht \xF6ffnen." };
  return steuerung ? eingriff(steuerung, { name, token }, b) : { fehler: "Der Server startet gerade." };
}
async function eingriff(st, s, b) {
  const jetzt = Date.now(), name = String(b.name ?? "");
  switch (b.was) {
    case "zustand":
      return zustand(st);
    case "frisch":
      vergissSpieler();
      for (const c of clients.values()) if (c.name && c.name.toLowerCase() === name.toLowerCase()) {
        const neu = await spieler(c.token).catch(() => void 0);
        if (neu === void 0) continue;
        if (!neu || neu.gesperrt) {
          send(c.ws, neu ? { t: "error", code: "banned", ...neu.gesperrt } : { t: "error", code: "not_authenticated" });
          c.ws.close();
          continue;
        }
        c.frei = neu.frei ?? null;
        c.sonder = neu.sonder ?? null;
        c.nur = neu.nur ?? null;
        c.admin = neu.admin;
        send(c.ws, { t: "neu" });
      }
      return { ok: true };
    case "betrieb":
      setzeBetrieb(b.betrieb ?? {});
      speichereKonfig();
      sagHinweis();
      log(`Verwaltung: ${s.name} hat Einstellungen ge\xE4ndert.`);
      return zustand(st);
    case "neustart":
      log(`Verwaltung: ${s.name} startet den Server neu.`);
      setTimeout(() => st.neustart("Neustart aus der Verwaltung"), 300);
      return { ok: true };
    case "trennen":
      for (const c of clients.values()) if (c.name === name) {
        send(c.ws, { t: "error", code: "kicked" });
        c.ws.close();
      }
      return zustand(st);
    case "beenden": {
      const l = lobbies.get(String(b.code ?? ""));
      if (l?.game) {
        anAlle(l, { t: "error", code: "match_closed" });
        endGame(l);
      }
      return zustand(st);
    }
    case "sperren": {
      const r = await rpc("fr_admin_ban", { p_token: s.token, p_username: name, p_art: b.art === "chat" ? "chat" : "mehrspieler", p_minutes: Math.max(0, Math.floor(Number(b.minuten) || 0)), p_grund: String(b.grund ?? "").slice(0, 200) }).then(() => null, (e) => e.message);
      vergissSpieler();
      if (!r && Number(b.minuten) > 0 && b.art !== "chat") {
        for (const c of clients.values()) if (c.name?.toLowerCase() === name.toLowerCase()) {
          send(c.ws, { t: "error", code: "banned", bis: new Date(jetzt + Number(b.minuten) * 6e4).toISOString(), grund: String(b.grund ?? "") });
          c.ws.close();
        }
      }
      return r ? { fehler: r === "not_found" ? "Diesen Spieler gibt es nicht." : "Sperren geht erst, wenn supabase/08 ausgef\xFChrt ist." } : { ok: true };
    }
    case "meldungen":
      return rpc("fr_admin_bans", { p_token: s.token }).catch(() => ({ bans: [], reports: [], fehlt: true }));
    case "erledigt":
      await rpc("fr_admin_report_done", { p_token: s.token, p_id: Number(b.id) }).catch(() => 0);
      return { ok: true };
  }
  return { fehler: "unbekannt" };
}
function webServer(st) {
  steuerung = st;
  return import_node_http.default.createServer((req, res) => {
    const pfad = (req.url ?? "/").split("?")[0];
    const antwort = (code, art, text2) => {
      res.writeHead(code, { "Content-Type": art + "; charset=utf-8", "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff", "X-Frame-Options": "DENY", "Referrer-Policy": "no-referrer", "Content-Security-Policy": "default-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'" });
      res.end(text2);
    };
    if (pfad === "/verwaltung" || pfad === "/verwaltung/") {
      antwort(200, "text/html", VERWALTUNG_HTML);
      return;
    }
    if (pfad === "/lebt") {
      antwort(200, "application/json", JSON.stringify({ ok: true, version: st.version, protokoll: PROTOCOL_VERSION, partien: laufende() }));
      return;
    }
    if (pfad === "/verwaltung/api" && req.method === "POST") {
      let raw = "";
      req.on("data", (c) => {
        raw += c;
        if (raw.length > 2e4) req.destroy();
      });
      req.on("end", () => {
        let b = {};
        try {
          b = JSON.parse(raw) ?? {};
        } catch {
        }
        api(st, adresse(req), b).then((r) => antwort(200, "application/json", JSON.stringify(r)), (e) => {
          logFehler("Verwaltung", e);
          antwort(500, "application/json", '{"fehler":"Fehler im Server, siehe Protokoll."}');
        });
      });
      return;
    }
    if (pfad !== "/") {
      antwort(404, "text/plain", "Nicht gefunden\n");
      return;
    }
    antwort(200, "text/plain", `Frangor-Server l\xE4uft. Spieler: ${angemeldete()}, Partien: ${laufende()}
`);
  });
}

// src/server/netz.ts
var MAX_JE_ADRESSE = 40;
var NACHRICHTEN_JE_S = 60;
function adresse(req) {
  const direkt = req.socket.remoteAddress ?? "", fern = String(req.headers["x-forwarded-for"] ?? "").split(",").pop().trim();
  return /^(::1|127\.|::ffff:127\.)/.test(direkt) && fern ? fern : direkt;
}
function verbunden(ws, req) {
  const ip = adresse(req), jetzt = Date.now();
  if (clients.size >= BETRIEB.maxSpieler * 1.5 || !/^(::1|127\.|::ffff:127\.)/.test(ip) && [...clients.values()].filter((c2) => c2.ip === ip).length >= MAX_JE_ADRESSE) {
    ws.close(1013);
    return;
  }
  const c = { ws, ip, name: null, token: "", admin: false, lobby: null, farbe: null, lastInvite: 0, seit: jetzt, zaehler: 0, sekunde: 0, letzteListe: 0, letztesSzenario: 0, rufe: [], lebt: true };
  clients.set(ws, c);
  ws.on("pong", () => {
    c.lebt = true;
  });
  ws.on("message", (data2) => {
    const s = Math.floor(Date.now() / 1e3);
    if (s !== c.sekunde) {
      c.sekunde = s;
      c.zaehler = 0;
    }
    if (++c.zaehler > NACHRICHTEN_JE_S * 4) {
      ws.terminate();
      return;
    }
    if (c.zaehler > NACHRICHTEN_JE_S) return;
    onMessage(c, data2.toString()).catch((e) => logFehler("Nachricht", e));
  });
  ws.on("error", () => {
  });
  ws.on("close", () => {
    if (c.name) verlasse(c, true);
    clients.delete(ws);
  });
}
function herzschlag() {
  for (const c of [...clients.values()]) {
    if (!c.lebt || !c.name && Date.now() - c.seit > 2e4) {
      c.ws.terminate();
      continue;
    }
    c.lebt = false;
    c.ws.ping();
  }
}
var funktionen = () => ({ offen: BETRIEB.offeneLobbys, schnell: BETRIEB.schnell, chat: BETRIEB.chat, zuschauer: BETRIEB.zuschauer, max: Math.min(MAX_HUMANS, BETRIEB.maxMenschen), clan: true });
function sagHinweis() {
  for (const c of clients.values()) if (c.name) send(c.ws, { t: "hinweis", text: BETRIEB.hinweis, funktionen: funktionen() });
}
var farbe = (v) => Array.isArray(v) && v.length === 3 && v.every((x2) => Number.isInteger(x2) && x2 >= 0 && x2 <= 255) ? v : null;
var fehler = (c, code, mehr = {}) => send(c.ws, { t: "error", code, ...mehr });
async function hallo(c, msg) {
  if (c.name) return;
  if (Number(msg.v) !== PROTOCOL_VERSION) {
    fehler(c, "old_version");
    return;
  }
  let s;
  try {
    s = await spieler(String(msg.token ?? "").slice(0, 200));
  } catch {
    fehler(c, "offline");
    c.ws.close();
    return;
  }
  if (clients.get(c.ws) !== c || c.name) return;
  if (!s) {
    fehler(c, "not_authenticated");
    return;
  }
  if (s.gesperrt) {
    fehler(c, "banned", { bis: s.gesperrt.bis, grund: s.gesperrt.grund });
    c.ws.close();
    return;
  }
  if (!s.admin && !geoeffnet() && ![...lobbies.values()].some((l) => l.game && l.members.some((m) => m.name === s.username))) {
    fehler(c, "closed", { von: BETRIEB.von, bis: BETRIEB.bis });
    c.ws.close();
    return;
  }
  if (!s.admin && angemeldete() >= BETRIEB.maxSpieler) {
    fehler(c, "server_full");
    c.ws.close();
    return;
  }
  if (s.email_fehlt) {
    fehler(c, "email_required");
    c.ws.close();
    return;
  }
  for (const o of clients.values()) if (o !== c && o.name === s.username) {
    fehler(o, "replaced");
    const l = o.lobby ? lobbies.get(o.lobby) : void 0, m = l?.members.find((x2) => x2.ws === o.ws);
    if (l && m && !l.game && !msg.quiet) {
      m.ws = c.ws;
      c.lobby = l.code;
      o.lobby = null;
    }
    o.ws.close();
  }
  c.name = s.username;
  c.token = String(msg.token ?? "");
  c.admin = s.admin;
  c.frei = s.frei ?? null;
  c.sonder = s.sonder ?? null;
  c.nur = s.nur ?? null;
  c.farbe = farbe(msg.farbe);
  if (s.stumm) chatKonto(c.name).stummBis = Math.max(chatKonto(c.name).stummBis, Date.parse(s.stumm) || 0);
  send(c.ws, { t: "welcome", name: c.name, invites: true, funktionen: funktionen(), hinweis: BETRIEB.hinweis, wertung: s.wertung ?? null });
  if (c.lobby) {
    broadcastLobby(lobbies.get(c.lobby));
    return;
  }
  if (!msg.quiet && rejoin(c)) return;
  for (const l of lobbies.values()) {
    const inv = l.invites.get(c.name.toLowerCase());
    if (inv && inv.until > Date.now()) send(c.ws, inviteMsg(l));
  }
}
async function onMessage(c, raw) {
  let msg;
  try {
    msg = JSON.parse(raw);
  } catch {
    return;
  }
  if (!msg || typeof msg !== "object") return;
  if (msg.t === "hello") {
    await hallo(c, msg);
    return;
  }
  if (!c.name) return;
  const name = c.name, l = c.lobby ? lobbies.get(c.lobby) : void 0, m = member(l, c), chef = !!l && !!m && l.host === name;
  const ziel = () => lobbies.get(String(msg.code ?? "").toUpperCase().trim());
  switch (msg.t) {
    case "create": {
      const neu = createLobby(c, msg.settings);
      if (gesperrteKarte(c, neu)) {
        verlasse(c);
        fehler(c, "admin_karte");
        break;
      }
      broadcastLobby(neu);
      break;
    }
    case "schnell":
      if (BETRIEB.schnell && !l?.game) schnellesSpiel(c, msg.duell === true);
      break;
    case "liste":
      if (Date.now() - c.letzteListe < 900) break;
      c.letzteListe = Date.now();
      send(c.ws, { t: "liste", lobbys: BETRIEB.offeneLobbys ? liste() : [], spieler: angemeldete() });
      break;
    case "join": {
      const z = ziel(), f = z ? tritBei(c, z) : "no_lobby";
      if (f) fehler(c, f, { zuschauer: !!z?.settings.zuschauer });
      else if (z) pruefeSchnell(z);
      break;
    }
    case "zuschauen": {
      const z = ziel(), f = z ? schaueZu(c, z) : "no_lobby";
      if (f) fehler(c, f);
      break;
    }
    case "rejoin":
      rejoin(c);
      break;
    case "leave":
      if (l) {
        verlasse(c);
        send(c.ws, { t: "left" });
      }
      break;
    case "invite": {
      if (Date.now() - c.lastInvite < 3e3) {
        fehler(c, "too_fast");
        break;
      }
      c.lastInvite = Date.now();
      const to = await friendName(c.token, String(msg.to ?? "").slice(0, 32));
      if (clients.get(c.ws) !== c) break;
      if (!to) {
        fehler(c, "not_friend");
        break;
      }
      if ([...lobbies.values()].some((x2) => x2.game && x2.members.some((y) => y.ws && y.name === to))) {
        fehler(c, "busy");
        break;
      }
      const jetzt = c.lobby ? lobbies.get(c.lobby) : void 0;
      if (msg.hierher && jetzt && !jetzt.game && member(jetzt, c)) {
        if (jetzt.host !== name) {
          fehler(c, "only_host");
          break;
        }
        jetzt.rauswurf.delete(to.toLowerCase());
        ladeEin(jetzt, to);
      } else ladeEin(createLobby(c, msg.settings, { mode: "duel" }), to);
      break;
    }
    case "decline": {
      const z = ziel(), inv = z?.invites.get(name.toLowerCase());
      if (!z || !inv) break;
      dropInvites(z, name.toLowerCase());
      for (const x2 of z.members) if (x2.name === z.host) send(x2.ws, { t: "invite_declined", to: inv.name });
      broadcastLobby(z);
      break;
    }
    case "settings":
      if (l && chef && !l.game && !l.schnell) {
        const vorher = JSON.stringify(l.settings);
        setzeEinstellungen(l, { ...msg.settings && typeof msg.settings === "object" ? msg.settings : {}, mode: l.settings.mode });
        begrenze(l, c);
        if (JSON.stringify(l.settings) !== vorher) for (const x2 of l.members) x2.bereit = false;
        broadcastLobby(l);
      }
      break;
    case "bereit":
      if (l && m && !l.game) {
        m.bereit = msg.an === true;
        broadcastLobby(l);
        pruefeSchnell(l);
      }
      break;
    case "farbe":
      if (m && !l.game) m.farbe = c.farbe = farbe(msg.farbe);
      break;
    case "team":
      if (l && m && !l.game) {
        const wen = typeof msg.name === "string" ? msg.name : name;
        if (wen === name || chef) setzeTeam(l, wen, Number(msg.team));
      }
      break;
    case "szenario": {
      if (!l || !chef || l.game || l.schnell) break;
      if (msg.sz !== null && Date.now() - c.letztesSzenario < 2e3) {
        fehler(c, "too_fast");
        break;
      }
      if (msg.sz !== null) c.letztesSzenario = Date.now();
      if (!(c.sonder?.szenario ?? !c.frei) && msg.sz !== null) {
        fehler(c, c.sonder?.szenario === false ? "admin_gesperrt" : "nur_vollversion");
        break;
      }
      const f = setzeSzenario2(l, msg.sz ?? null);
      if (f) fehler(c, f);
      break;
    }
    case "reich":
      if (l && m && !l.game) waehleReich(l, m, Number(msg.nr) || 0);
      break;
    case "raus":
      if (l && chef) wirfRaus(l, String(msg.name ?? ""));
      break;
    case "start":
      if (!l || !chef || l.game) break;
      if (istDuell(l) && l.members.length !== 2) break;
      if (!darfStarten()) {
        fehler(c, "too_many_matches");
        break;
      }
      if (l.members.some((x2) => {
        const k = clients.get(x2.ws);
        return k && gesperrteKarte(k, l);
      })) {
        fehler(c, "admin_karte");
        break;
      }
      dropInvites(l);
      startGame(l);
      break;
    case "ready":
      if (m) m.ready = true;
      break;
    case "cmd": {
      if (!l?.game || !m) break;
      const cmd = String(msg.c ?? ""), now = Date.now();
      if (!Object.prototype.hasOwnProperty.call(COMMANDS, cmd)) break;
      m.cmdTimes = m.cmdTimes.filter((x2) => now - x2 < 1e3);
      if (m.cmdTimes.length >= 25) break;
      m.cmdTimes.push(now);
      befehl(l, m, cmd, msg.a);
      break;
    }
    case "resync":
      if (l?.game) {
        log(`Lobby ${l.code}: Abgleich f\xFCr ${name}.`);
        l.frisch.add(c.ws);
      }
      break;
    case "aufgeben":
      if (l && m) gibAuf(l, m);
      break;
    case "revanche":
      if (l && m && darfStarten()) revanche(l, m);
      break;
    case "lobby":
      if (l && chef && l.overAt) endGame(l);
      break;
    // nach dem Ende alle zurück in die Lobby
    case "pause":
      if (l && m) pause(l, m, msg.an === true);
      break;
    case "chat":
      if (l) chat(c, l, m, msg.an === "team" ? "team" : "alle", String(msg.text ?? ""));
      break;
    case "ruf": {
      const nr = Number(msg.nr);
      if (!l || !m || !Number.isInteger(nr) || nr < 0 || nr >= RUFE.length || !tempo(c)) break;
      verteileText(l, m, msg.an === "team" ? "team" : "alle", { t: "ruf", von: name, nr, an: msg.an === "team" ? "team" : "alle" });
      break;
    }
    case "marke": {
      const cell = Number(msg.cell);
      if (!l?.game || !m || m.aufgegeben || !Number.isInteger(cell) || cell < 0 || cell >= l.game.N || !tempo(c)) break;
      verteileText(l, m, "team", { t: "marke", von: name, pid: m.pid, cell });
      break;
    }
    case "admin": {
      if (!c.admin) break;
      send(c.ws, { t: "admin", nr: Number(msg.nr) || 0, r: await ausDemSpiel(name, c.token, msg).catch((e) => {
        logFehler("Verwaltung", e);
        return { fehler: "Fehler im Server, siehe Protokoll." };
      }) });
      break;
    }
    case "steam": {
      if (Date.now() - c.lastInvite < 3e3) {
        fehler(c, "too_fast");
        break;
      }
      c.lastInvite = Date.now();
      const f = await steamKauf(c.token, String(msg.ticket ?? ""));
      if (!f) {
        c.frei = null;
        send(c.ws, { t: "neu" });
      }
      send(c.ws, { t: "kauf", ok: !f, code: f });
      break;
    }
    // Clans: Mitglieder und Anfragen gehen direkt über die Datenbank, hier nur, was geprüft oder verteilt werden muss
    case "clan_liste":
      if (Date.now() - c.letzteListe >= 900) {
        c.letzteListe = Date.now();
        await clanListe(c);
      }
      break;
    case "clan_chat":
      await clanChat(c, String(msg.text ?? ""));
      break;
    case "clan_fordern":
      await fordere(c, msg);
      break;
    case "clan_speichern":
      if (Date.now() - c.lastInvite < 2e3) {
        send(c.ws, { t: "clan_nein", grund: "schnell" });
        break;
      }
      c.lastInvite = Date.now();
      await speichereClan(c, msg);
      break;
    case "melden": {
      const wen = String(msg.name ?? "").slice(0, 32), k = chatKonto(name);
      const zeilen = l?.chat.filter((z) => Date.now() - z.z < 15 * 6e4 && z.fuer.has(name)).slice(-30).map(({ n, t, an, z }) => ({ n, t, an, z })) ?? [];
      if (Date.now() - k.letzteMeldung < 2e4) {
        fehler(c, "too_fast");
        break;
      }
      if (wen === name || !zeilen.some((z) => z.n === wen)) break;
      k.letzteMeldung = Date.now();
      log(`Chat-Meldung von ${name} \xFCber ${wen}.`);
      send(c.ws, { t: "gemeldet", name: wen, ok: await meldeChat(name, wen, zeilen) });
      break;
    }
  }
}
function tempo(c) {
  const t = Date.now();
  c.rufe = c.rufe.filter((x2) => t - x2 < 5e3);
  if (c.rufe.length >= 4) return false;
  c.rufe.push(t);
  return true;
}
function verteileText(l, m, an, msg) {
  if (an === "alle") {
    anAlle(l, msg);
    return alleDa(l);
  }
  const g = l.game, ich = g?.players[m.pid], s = JSON.stringify(msg), fuer = /* @__PURE__ */ new Set();
  for (const x2 of l.members) if (x2 === m || (g ? ich?.allies.has(x2.pid) : m.team && x2.team === m.team)) {
    send(x2.ws, s);
    if (x2.ws) fuer.add(x2.name);
  }
  return fuer;
}
var alleDa = (l) => new Set([...l.members.filter((x2) => x2.ws), ...l.zuschauer].map((x2) => x2.name));
function chat(c, l, m, an, roh) {
  const nein3 = (grund2, mehr = {}) => send(c.ws, { t: "chat_nein", grund: grund2, ...mehr });
  if (!BETRIEB.chat || !l.settings.chat) {
    nein3("aus");
    return;
  }
  if (l.game && !l.overAt && (!m || m.aufgegeben)) {
    nein3("zuschauer");
    return;
  }
  const k = chatKonto(c.name), u = k.nachricht([...roh.slice(0, 1e3)].slice(0, CHAT_LAENGE).join(""), Date.now());
  if (u.art === "nein") {
    if (u.sperre) {
      log(`Chat: ${c.name} ist ${u.sperre} Minuten stumm (${u.grund}).`);
      meldeStumm(c.name, u.sperre, u.grund ?? "");
    }
    if (u.text || u.ablehnung) nein3(u.ablehnung ?? "spam", u.ablehnung === "stumm" || u.sperre ? { bis: k.stummBis } : {});
    return;
  }
  const msg = { t: "chat", von: c.name, text: u.text, an, zuschauer: !m };
  let fuer;
  if (m) fuer = verteileText(l, m, an, msg);
  else {
    anAlle(l, msg);
    fuer = alleDa(l);
  }
  l.chat.push({ n: c.name, t: u.text, an: m ? an : "alle", z: Date.now(), fuer });
  if (l.chat.length > 80) l.chat.shift();
}

// src/server/post.ts
var import_node_net = __toESM(require("node:net"));
var import_node_tls = __toESM(require("node:tls"));
var ENDE = {
  de: "Der Code gilt 10 Minuten. Gib ihn an niemanden weiter, auch nicht an jemanden von Frangor. Wenn du das nicht warst, kannst du diese E-Mail l\xF6schen.",
  en: "The code is valid for 10 minutes. Never share it with anyone, not even someone from Frangor. If this wasn\u2019t you, you can delete this e-mail.",
  es: "El c\xF3digo es v\xE1lido durante 10 minutos. No se lo des a nadie, tampoco a alguien de Frangor. Si no has sido t\xFA, puedes borrar este correo.",
  pt: "O c\xF3digo vale por 10 minutos. N\xE3o o passes a ningu\xE9m, nem a algu\xE9m do Frangor. Se n\xE3o foste tu, podes apagar este e-mail.",
  fr: "Le code est valable 10 minutes. Ne le donne \xE0 personne, m\xEAme pas \xE0 quelqu\u2019un de Frangor. Si ce n\u2019\xE9tait pas toi, tu peux supprimer cet e-mail.",
  ru: "\u041A\u043E\u0434 \u0434\u0435\u0439\u0441\u0442\u0432\u0443\u0435\u0442 10 \u043C\u0438\u043D\u0443\u0442. \u041D\u0435 \u0441\u043E\u043E\u0431\u0449\u0430\u0439 \u0435\u0433\u043E \u043D\u0438\u043A\u043E\u043C\u0443, \u0434\u0430\u0436\u0435 \u0441\u043E\u0442\u0440\u0443\u0434\u043D\u0438\u043A\u0430\u043C Frangor. \u0415\u0441\u043B\u0438 \u044D\u0442\u043E \u0431\u044B\u043B \u043D\u0435 \u0442\u044B, \u043F\u0440\u043E\u0441\u0442\u043E \u0443\u0434\u0430\u043B\u0438 \u043F\u0438\u0441\u044C\u043C\u043E.",
  zh: "\u9A8C\u8BC1\u7801 10 \u5206\u949F\u5185\u6709\u6548\u3002\u8BF7\u52FF\u544A\u8BC9\u4EFB\u4F55\u4EBA\uFF0C\u5305\u62EC\u81EA\u79F0 Frangor \u7684\u4EBA\u3002\u5982\u679C\u4E0D\u662F\u4F60\u672C\u4EBA\u64CD\u4F5C\uFF0C\u5220\u9664\u6B64\u90AE\u4EF6\u5373\u53EF\u3002",
  pl: "Kod jest wa\u017Cny 10 minut. Nie podawaj go nikomu, nawet osobie z Frangor. Je\u015Bli to nie ty, mo\u017Cesz usun\u0105\u0107 t\u0119 wiadomo\u015B\u0107."
};
var TEXTE = {
  de: { neu: ["Dein Best\xE4tigungscode: {code}", "Willkommen bei Frangor! Mit diesem Code schlie\xDFt du deine Anmeldung ab: {code}"], adresse: ["Dein Best\xE4tigungscode: {code}", "Mit diesem Code verbindest du die E-Mail-Adresse mit deinem Konto: {code}"], passwort: ["Neues Passwort: {code}", "Mit diesem Code setzt du ein neues Passwort: {code}"], vergeben: ["Du hast schon ein Konto", "Jemand wollte mit deiner E-Mail-Adresse ein Konto bei Frangor anlegen, aber es gibt schon eines. Wenn du dein Passwort vergessen hast, kannst du im Spiel ein neues anfordern."], gewechselt: ["Deine E-Mail-Adresse wurde ge\xE4ndert", "Dein Konto bei Frangor hat jetzt eine andere E-Mail-Adresse. Wenn du das nicht warst, melde dich bitte gleich bei uns."] },
  en: { neu: ["Your confirmation code: {code}", "Welcome to Frangor! Use this code to finish signing up: {code}"], adresse: ["Your confirmation code: {code}", "Use this code to link this e-mail address to your account: {code}"], passwort: ["New password: {code}", "Use this code to set a new password: {code}"], vergeben: ["You already have an account", "Someone tried to create a Frangor account with your e-mail address, but there already is one. If you forgot your password, you can request a new one in the game."], gewechselt: ["Your e-mail address was changed", "Your Frangor account now uses a different e-mail address. If this wasn\u2019t you, please contact us right away."] },
  es: { neu: ["Tu c\xF3digo de confirmaci\xF3n: {code}", "\xA1Bienvenido a Frangor! Con este c\xF3digo terminas tu registro: {code}"], adresse: ["Tu c\xF3digo de confirmaci\xF3n: {code}", "Con este c\xF3digo vinculas esta direcci\xF3n a tu cuenta: {code}"], passwort: ["Nueva contrase\xF1a: {code}", "Con este c\xF3digo pones una contrase\xF1a nueva: {code}"], vergeben: ["Ya tienes una cuenta", "Alguien intent\xF3 crear una cuenta de Frangor con tu direcci\xF3n, pero ya existe una. Si olvidaste tu contrase\xF1a, puedes pedir una nueva en el juego."], gewechselt: ["Tu direcci\xF3n de correo ha cambiado", "Tu cuenta de Frangor usa ahora otra direcci\xF3n de correo. Si no has sido t\xFA, escr\xEDbenos cuanto antes."] },
  pt: { neu: ["O teu c\xF3digo de confirma\xE7\xE3o: {code}", "Bem-vindo ao Frangor! Com este c\xF3digo concluis o registo: {code}"], adresse: ["O teu c\xF3digo de confirma\xE7\xE3o: {code}", "Com este c\xF3digo ligas este endere\xE7o \xE0 tua conta: {code}"], passwort: ["Nova palavra-passe: {code}", "Com este c\xF3digo defines uma nova palavra-passe: {code}"], vergeben: ["J\xE1 tens uma conta", "Algu\xE9m tentou criar uma conta no Frangor com o teu endere\xE7o, mas j\xE1 existe uma. Se te esqueceste da palavra-passe, podes pedir uma nova no jogo."], gewechselt: ["O teu endere\xE7o de e-mail foi alterado", "A tua conta do Frangor usa agora outro endere\xE7o de e-mail. Se n\xE3o foste tu, contacta-nos j\xE1."] },
  fr: { neu: ["Ton code de confirmation : {code}", "Bienvenue sur Frangor ! Avec ce code, tu termines ton inscription : {code}"], adresse: ["Ton code de confirmation : {code}", "Avec ce code, tu relies cette adresse \xE0 ton compte : {code}"], passwort: ["Nouveau mot de passe : {code}", "Avec ce code, tu choisis un nouveau mot de passe : {code}"], vergeben: ["Tu as d\xE9j\xE0 un compte", "Quelqu\u2019un a voulu cr\xE9er un compte Frangor avec ton adresse, mais il en existe d\xE9j\xE0 un. Si tu as oubli\xE9 ton mot de passe, tu peux en demander un nouveau dans le jeu."], gewechselt: ["Ton adresse e-mail a \xE9t\xE9 modifi\xE9e", "Ton compte Frangor utilise maintenant une autre adresse e-mail. Si ce n\u2019\xE9tait pas toi, contacte-nous tout de suite."] },
  ru: { neu: ["\u0422\u0432\u043E\u0439 \u043A\u043E\u0434 \u043F\u043E\u0434\u0442\u0432\u0435\u0440\u0436\u0434\u0435\u043D\u0438\u044F: {code}", "\u0414\u043E\u0431\u0440\u043E \u043F\u043E\u0436\u0430\u043B\u043E\u0432\u0430\u0442\u044C \u0432 Frangor! \u042D\u0442\u0438\u043C \u043A\u043E\u0434\u043E\u043C \u0442\u044B \u0437\u0430\u0432\u0435\u0440\u0448\u0438\u0448\u044C \u0440\u0435\u0433\u0438\u0441\u0442\u0440\u0430\u0446\u0438\u044E: {code}"], adresse: ["\u0422\u0432\u043E\u0439 \u043A\u043E\u0434 \u043F\u043E\u0434\u0442\u0432\u0435\u0440\u0436\u0434\u0435\u043D\u0438\u044F: {code}", "\u042D\u0442\u043E\u0442 \u043A\u043E\u0434 \u043F\u0440\u0438\u0432\u044F\u0436\u0435\u0442 \u0430\u0434\u0440\u0435\u0441 \u043A \u0442\u0432\u043E\u0435\u043C\u0443 \u0430\u043A\u043A\u0430\u0443\u043D\u0442\u0443: {code}"], passwort: ["\u041D\u043E\u0432\u044B\u0439 \u043F\u0430\u0440\u043E\u043B\u044C: {code}", "\u0421 \u044D\u0442\u0438\u043C \u043A\u043E\u0434\u043E\u043C \u043C\u043E\u0436\u043D\u043E \u0437\u0430\u0434\u0430\u0442\u044C \u043D\u043E\u0432\u044B\u0439 \u043F\u0430\u0440\u043E\u043B\u044C: {code}"], vergeben: ["\u0423 \u0442\u0435\u0431\u044F \u0443\u0436\u0435 \u0435\u0441\u0442\u044C \u0430\u043A\u043A\u0430\u0443\u043D\u0442", "\u041A\u0442\u043E-\u0442\u043E \u043F\u044B\u0442\u0430\u043B\u0441\u044F \u0441\u043E\u0437\u0434\u0430\u0442\u044C \u0430\u043A\u043A\u0430\u0443\u043D\u0442 Frangor \u043D\u0430 \u0442\u0432\u043E\u0439 \u0430\u0434\u0440\u0435\u0441, \u043D\u043E \u043E\u043D \u0443\u0436\u0435 \u0441\u0443\u0449\u0435\u0441\u0442\u0432\u0443\u0435\u0442. \u0415\u0441\u043B\u0438 \u0442\u044B \u0437\u0430\u0431\u044B\u043B \u043F\u0430\u0440\u043E\u043B\u044C, \u043D\u043E\u0432\u044B\u0439 \u043C\u043E\u0436\u043D\u043E \u0437\u0430\u043F\u0440\u043E\u0441\u0438\u0442\u044C \u0432 \u0438\u0433\u0440\u0435."], gewechselt: ["\u0422\u0432\u043E\u0439 \u0430\u0434\u0440\u0435\u0441 \u043F\u043E\u0447\u0442\u044B \u0438\u0437\u043C\u0435\u043D\u0451\u043D", "\u0423 \u0442\u0432\u043E\u0435\u0433\u043E \u0430\u043A\u043A\u0430\u0443\u043D\u0442\u0430 Frangor \u0442\u0435\u043F\u0435\u0440\u044C \u0434\u0440\u0443\u0433\u043E\u0439 \u0430\u0434\u0440\u0435\u0441 \u043F\u043E\u0447\u0442\u044B. \u0415\u0441\u043B\u0438 \u044D\u0442\u043E \u0431\u044B\u043B \u043D\u0435 \u0442\u044B, \u0441\u0440\u0430\u0437\u0443 \u043D\u0430\u043F\u0438\u0448\u0438 \u043D\u0430\u043C."] },
  zh: { neu: ["\u4F60\u7684\u9A8C\u8BC1\u7801\uFF1A{code}", "\u6B22\u8FCE\u6765\u5230 Frangor\uFF01\u7528\u6B64\u9A8C\u8BC1\u7801\u5B8C\u6210\u6CE8\u518C\uFF1A{code}"], adresse: ["\u4F60\u7684\u9A8C\u8BC1\u7801\uFF1A{code}", "\u7528\u6B64\u9A8C\u8BC1\u7801\u5C06\u8BE5\u90AE\u7BB1\u7ED1\u5B9A\u5230\u4F60\u7684\u8D26\u53F7\uFF1A{code}"], passwort: ["\u65B0\u5BC6\u7801\u9A8C\u8BC1\u7801\uFF1A{code}", "\u7528\u6B64\u9A8C\u8BC1\u7801\u8BBE\u7F6E\u65B0\u5BC6\u7801\uFF1A{code}"], vergeben: ["\u4F60\u5DF2\u6709\u8D26\u53F7", "\u6709\u4EBA\u60F3\u7528\u4F60\u7684\u90AE\u7BB1\u6CE8\u518C Frangor \u8D26\u53F7\uFF0C\u4F46\u8BE5\u90AE\u7BB1\u5DF2\u6709\u8D26\u53F7\u3002\u5982\u679C\u5FD8\u8BB0\u5BC6\u7801\uFF0C\u53EF\u4EE5\u5728\u6E38\u620F\u4E2D\u91CD\u65B0\u8BBE\u7F6E\u3002"], gewechselt: ["\u4F60\u7684\u90AE\u7BB1\u5DF2\u66F4\u6539", "\u4F60\u7684 Frangor \u8D26\u53F7\u73B0\u5728\u4F7F\u7528\u53E6\u4E00\u4E2A\u90AE\u7BB1\u3002\u5982\u679C\u4E0D\u662F\u4F60\u672C\u4EBA\u64CD\u4F5C\uFF0C\u8BF7\u7ACB\u5373\u8054\u7CFB\u6211\u4EEC\u3002"] },
  pl: { neu: ["Tw\xF3j kod potwierdzenia: {code}", "Witaj we Frangor! Tym kodem doko\u0144czysz rejestracj\u0119: {code}"], adresse: ["Tw\xF3j kod potwierdzenia: {code}", "Tym kodem po\u0142\u0105czysz ten adres ze swoim kontem: {code}"], passwort: ["Nowe has\u0142o: {code}", "Tym kodem ustawisz nowe has\u0142o: {code}"], vergeben: ["Masz ju\u017C konto", "Kto\u015B pr\xF3bowa\u0142 za\u0142o\u017Cy\u0107 konto Frangor na tw\xF3j adres, ale takie konto ju\u017C istnieje. Je\u015Bli nie pami\u0119tasz has\u0142a, mo\u017Cesz ustawi\u0107 nowe w grze."], gewechselt: ["Tw\xF3j adres e-mail zosta\u0142 zmieniony", "Twoje konto Frangor u\u017Cywa teraz innego adresu e-mail. Je\u015Bli to nie ty, od razu si\u0119 z nami skontaktuj."] }
};
var b643 = (s) => Buffer.from(s, "utf8").toString("base64");
var kopf = (s) => {
  const out = [];
  let t = "";
  for (const c of s) {
    if (Buffer.byteLength(t + c) > 42) {
      out.push(t);
      t = "";
    }
    t += c;
  }
  out.push(t);
  return out.map((x2) => `=?UTF-8?B?${b643(x2)}?=`).join("\r\n ");
};
function brief(m, von) {
  let betreff, inhalt;
  if ("betreff" in m) {
    betreff = m.betreff.replace(/[\r\n]+/g, " ");
    inhalt = m.text.replace(/\r?\n/g, "\r\n");
  } else {
    const sp = TEXTE[m.sprache] ? m.sprache : "en", [b, text2] = TEXTE[sp][m.art], code = m.daten?.code ?? "", setze = (s) => s.replace(/\{code\}/g, code);
    betreff = setze(b);
    inhalt = [setze(text2), ...code ? [ENDE[sp]] : [], "Frangor"].join("\r\n\r\n");
  }
  return [
    `From: Frangor <${von}>`,
    `To: <${m.an}>`,
    `Subject: ${kopf(betreff)}`,
    `Date: ${(/* @__PURE__ */ new Date()).toUTCString().replace("GMT", "+0000")}`,
    `Message-ID: <${m.id}.${Date.now()}@${von.split("@")[1]}>`,
    "MIME-Version: 1.0",
    "Content-Type: text/plain; charset=utf-8",
    "Content-Transfer-Encoding: base64",
    "Auto-Submitted: auto-generated",
    "",
    b643(inhalt).replace(/.{76}/g, "$&\r\n"),
    ""
  ].join("\r\n");
}
var sauber = (a) => /^[^\s@<>",;:\\()[\]]+@[A-Za-z0-9.-]+$/.test(a);
function verschicke(p, mails, fertig, sicher = true) {
  return new Promise((ok, nein3) => {
    let s, puffer = "", warten = null;
    const zeilen = [];
    const daten = (d) => {
      puffer += d.toString();
      let i2;
      while ((i2 = puffer.indexOf("\n")) >= 0) {
        const z = puffer.slice(0, i2).trimEnd();
        puffer = puffer.slice(i2 + 1);
        if (/^\d{3}(?: |$)/.test(z)) {
          if (warten) {
            const w = warten;
            warten = null;
            w(z);
          } else zeilen.push(z);
        }
      }
    };
    const an = (x2) => {
      s = x2;
      x2.on("data", daten);
      x2.on("error", nein3);
      x2.setTimeout(2e4, () => x2.destroy(new Error("Postfach antwortet nicht")));
    };
    const antwort = () => new Promise((r) => {
      const z = zeilen.shift();
      if (z) r(z);
      else warten = r;
    });
    const sag = async (z, code, name = z ?? "Begr\xFC\xDFung") => {
      if (z !== null) s.write(z + "\r\n");
      const a = await antwort();
      if (!a.startsWith(code)) throw new Error(`${name}: ${a}`);
      return a;
    };
    const ablauf = async () => {
      await sag(null, "2");
      await sag("EHLO frangor", "2", "EHLO");
      if (sicher && !(s instanceof import_node_tls.default.TLSSocket)) {
        await sag("STARTTLS", "2");
        s.removeAllListeners();
        an(import_node_tls.default.connect({ socket: s, servername: p.host }));
        await new Promise((r) => s.once("secureConnect", r));
        await sag("EHLO frangor", "2", "EHLO");
      }
      if (p.user) await sag(`AUTH PLAIN ${b643(`\0${p.user}\0${p.pass}`)}`, "2", "Anmeldung am Postfach");
      for (const m of mails) {
        if (!sauber(m.an)) {
          fertig(m);
          continue;
        }
        try {
          await sag(`MAIL FROM:<${p.von}>`, "2", "MAIL");
          await sag(`RCPT TO:<${m.an}>`, "2", "RCPT");
          await sag("DATA", "3");
          await sag(brief(m, p.von).replace(/\r\n\./g, "\r\n..") + "\r\n.", "2", "Inhalt");
          fertig(m);
        } catch (e) {
          log("E-Mail nicht angenommen:", e.message.replace(/<[^>]*>/g, "<\u2026>"));
          await sag("RSET", "2");
        }
      }
      s.write("QUIT\r\n");
      s.end();
    };
    an(sicher && p.port === 465 ? import_node_tls.default.connect({ host: p.host, port: p.port, servername: p.host }) : import_node_net.default.connect(p.port, p.host));
    ablauf().then(ok, (e) => {
      s.destroy();
      nein3(e);
    });
  });
}
var laeuft = false;
var aus = 0;
async function leere(holen, fertig) {
  try {
    const mails = await rpc(holen, { p_key: konfig.schluessel });
    if (mails?.length) await verschicke(konfig.post, mails, (m) => {
      void rpc(fertig, { p_key: konfig.schluessel, p_id: m.id }).catch(() => 0);
    });
  } catch (e) {
    if (e instanceof RpcFehler && e.status === 404) return;
    throw e;
  }
}
async function postRunde() {
  if (laeuft || !konfig.post || !konfig.schluessel || Date.now() < aus) return;
  laeuft = true;
  try {
    await leere("fr_srv_mails", "fr_srv_mail_done");
    await leere("fr_srv_post", "fr_srv_post_done");
  } catch (e) {
    aus = Date.now() + 6e4;
    log("E-Mails gerade nicht m\xF6glich:", e.message);
  } finally {
    laeuft = false;
  }
}

// src/server/main.ts
var PORT = Number(argVal("--port") ?? 8787);
var VERSION = (() => {
  try {
    return String(JSON.parse(import_node_fs5.default.readFileSync(import_node_path5.default.join(PROGRAMM, "version.json"), "utf8")).version);
  } catch {
    return "unbekannt";
  }
})();
for (const s of [process.stdout, process.stderr]) s.on("error", () => {
});
process.on("uncaughtException", (e) => logFehler("unerwartet", e));
process.on("unhandledRejection", (e) => logFehler("unerwartet", e));
var publicUrl = null;
var announce = async (url = publicUrl) => {
  if (!neben) await melde(geoeffnet() ? url : null, { players: angemeldete(), lobbies: lobbies.size, games: laufende(), v: PROTOCOL_VERSION, until: BETRIEB.bis || null, von: BETRIEB.von || null, hinweis: BETRIEB.hinweis });
};
var neben = hatArg("--neben");
var stopping = false;
async function shutdown(reason, neustart = false, wartend = neustart) {
  if (stopping) return;
  stopping = true;
  log(`Server wird beendet (${reason}) \u2026`);
  for (const l of lobbies.values()) try {
    if (l.timer) clearInterval(l.timer);
    sichere(l, true);
  } catch (e) {
    logFehler("Sicherung", e);
  }
  for (const c of clients.values()) send(c.ws, { t: "error", code: wartend ? "server_restart" : "server_stop" });
  if (!neustart) await Promise.race([announce(null), new Promise((r) => setTimeout(r, 4e3))]);
  setTimeout(() => process.exit(neustart ? 75 : 0), 200);
}
process.on("SIGINT", () => {
  void shutdown("Strg+C");
});
process.on("SIGTERM", () => {
  void shutdown("beendet", false, true);
});
process.on("disconnect", () => {
  void shutdown("Startprogramm weg", false, true);
});
process.on("message", (m) => {
  if (m === "neustart") void shutdown("Aktualisierung", true);
  else if (m === "neben" || m === "haupt") {
    neben = m === "neben";
    if (!neben && publicUrl) void announce();
  }
});
async function main() {
  console.log(`Frangor-Server ${VERSION}`);
  ladeKonfig();
  ladeErgebnisse();
  log(`${ladeKarten()} Karten geladen.`);
  await pruefeZugang();
  const web = webServer({ version: VERSION, neustart: (g) => {
    void shutdown(g, true);
  }, stand: () => ({ adresse: publicUrl }) });
  const wss = new import_websocket_server.default({
    server: web,
    maxPayload: 512 * 1024,
    // Komprimiert nur größere Nachrichten (Spielstände), kleine Takte bleiben, wie sie sind, um keine unnötige Rechenzeit zu brauchen
    perMessageDeflate: { threshold: 1024 }
  });
  wss.on("connection", verbunden);
  wss.on("error", (e) => {
    log(`Port ${PORT} geht nicht: ${e.message}`);
    process.exit(1);
  });
  const n = stelleWiederHer(neueLobby);
  if (n) log(`${n} Partie(n) von vorhin warten auf ihre Spieler.`);
  web.listen(PORT, hatArg("--nur-lokal") ? "127.0.0.1" : void 0, () => {
    log(`L\xE4uft auf Port ${PORT}. Beenden mit Strg+C.`);
    process.send?.("bereit");
  });
  if (!konfig.adresse) log("In frontier-server.json fehlt die \u201Eadresse\u201C. So ist der Server nur auf diesem Rechner erreichbar.");
  publicUrl = konfig.adresse ?? `ws://localhost:${PORT}`;
  void announce();
  setInterval(herzschlag, 2e4);
  setInterval(pflege, 1e3);
  setInterval(() => {
    if (publicUrl) void announce();
  }, 6e4);
  setInterval(() => {
    void sendeErgebnisse();
  }, 3e4);
  void sendeErgebnisse();
  setInterval(() => {
    if (!neben) void postRunde();
  }, 4e3);
}
void main().catch((e) => {
  logFehler("Start", e);
  process.exit(1);
});
