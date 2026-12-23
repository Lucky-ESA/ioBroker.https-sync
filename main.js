"use strict";

/*
 * Created with @iobroker/create-adapter v3.1.5
 */

// The adapter-core module gives you access to the core ioBroker functions
// you need to create an adapter
const utils = require("@iobroker/adapter-core");
const crypto = require("node:crypto");
const { HttpsSyncMqtt } = require("./lib/mqtt");
const helper = require("./lib/helper");

class HttpsSync extends utils.Adapter {
    /**
     * @param {Partial<utils.AdapterOptions>} [options] - Adapter options
     */
    constructor(options) {
        super({
            ...options,
            name: "https-sync",
        });
        this.on("ready", this.onReady.bind(this));
        this.on("stateChange", this.onStateChange.bind(this));
        this.on("objectChange", this.onObjectChange.bind(this));
        this.on("message", this.onMessage.bind(this));
        this.on("unload", this.onUnload.bind(this));
        this.createDataPoint = helper.createDataPoint;
        this.createInfos = helper.createInfos;
        this.initLimitStates = helper.initLimitStates;
        this.lang = "de";
        this.enum_object = {};
        this.enum_states = {};
        this.ada_subscribe = {};
        this.double = {};
        this.mqtt = null;
        this.DEBOUNCE_MS = 1000; // 1 second of quiet time after the last event
        this.MAX_WAIT_MS = 5000; // Maximum collection time of 5 seconds
        this.eventBuffer = new Map();
        this.debounceTimer = null;
        this.maxWaitTimer = null;
        this.networkUnblockTimer = null;
        this.midnightResetTimer = null;
        this.stopAdapter = false;
        this.restartLimit = {
            restartCount: 0,
            restartLast: 0,
            restartTime: "",
            restartLimit: 10,
            day: "01-01",
        };
        this.requestErrorLimit = {
            requestErrorCount: 0,
            requestErrorLast: 0,
            requestErrorTime: "",
            requestErrorLimit: 10,
            day: "01-01",
        };
        this.authState = {
            deviceId: "",
            accessToken: null,
            refreshToken: null,
            expiresAt: 0,
        };
        this.networkOfflineState = {
            count: 0,
            limit: 5,
            blockedUntil: 0,
        };
    }

    /**
     * Is called when databases are connected and adapter received configuration.
     */
    async onReady() {
        await this.setState("info.connection", false, true);

        // Check instance settings
        if (typeof this.config.login_url !== "string" || this.config.login_url == "") {
            this.log.warn("Login URL missing!");
            return;
        }
        if (typeof this.config.states_url !== "string" || this.config.states_url == "") {
            this.log.warn("State URL missing!");
            return;
        }
        if (typeof this.config.apikey !== "string" || this.config.apikey == "") {
            this.log.warn("API-Key missing!");
            return;
        }
        if (typeof this.config.secretKey !== "string" || this.config.secretKey == "") {
            this.log.warn("Secret-Key missing!");
            return;
        }
        if (typeof this.config.mqtt_address !== "string" || this.config.mqtt_address == "") {
            this.log.warn("MQTT-Address missing!");
            return;
        }
        if (typeof this.config.mqtt_pw !== "string" || this.config.mqtt_pw == "") {
            this.log.warn("MQTT-Password missing!");
            return;
        }
        if (typeof this.config.mqtt_user !== "string" || this.config.mqtt_user == "") {
            this.log.warn("MQTT-User missing!");
            return;
        }

        // 0. Create objects
        await this.initLimitStates();
        await this.createInfos();

        // 1. Read out stored states
        const session = await this.getStateAsync(`state.session`);
        if (session && session.val != null && typeof session.val === "string" && session.val.length > 10) {
            try {
                this.authState = JSON.parse(this.decrypt(session.val));
                this.log.debug(`Use old session data!`);
            } catch (e) {
                this.log.debug(`Use new session data! - ${e}`);
            }
        }

        const errCount = await this.getStateAsync(`state.requestErrorLimit`);
        if (errCount && errCount.val != null && typeof errCount.val === "string" && errCount.val.startsWith("{")) {
            const infoErrCount = JSON.parse(errCount.val);
            if (Object.keys(infoErrCount).length === 5) {
                this.log.debug(`Use old requestErrorLimit data!`);
                this.requestErrorLimit = infoErrCount;
            }
        }

        const resCount = await this.getStateAsync(`state.restartLimit`);
        if (resCount && resCount.val != null && typeof resCount.val === "string" && resCount.val.startsWith("{")) {
            const infoCount = JSON.parse(resCount.val);
            if (Object.keys(infoCount).length === 5) {
                this.log.debug(`Use old restartLimit data!`);
                this.restartLimit = infoCount;
            }
        }

        const netState = await this.getStateAsync(`state.networkOfflineState`);
        if (netState && netState.val != null && typeof netState.val === "string" && netState.val.startsWith("{")) {
            try {
                const parsed = JSON.parse(netState.val);
                this.networkOfflineState = {
                    count: parsed.count || 0,
                    limit: 5,
                    blockedUntil: parsed.blockedUntil || 0,
                };
                this.log.debug(`Use old networkOfflineState data!`);
            } catch (e) {
                this.log.warn(`Could not parse networkOfflineState: ${e.message}`);
            }
        }

        // 2. synchronize stored values
        await this.updateLastSyncState(0, 0); // Checks upon startup whether a new day has begun
        this.scheduleMidnightSyncReset();
        await this.saveNetworkOfflineState();
        await this.setRequestErrorCount();

        // 3. If a 1-hour lockout is still active after a restart -> start the timer
        if (this.networkOfflineState.blockedUntil > Date.now()) {
            this.scheduleNetworkUnblock();
        }

        // 4. Check & increment restart limit
        let diffTime = new Date().getTime() - this.restartLimit.restartLast;
        const actualWeek = this.getWeek();
        if (diffTime > 24 * 60 * 1000 * 60 || this.restartLimit.day != actualWeek) {
            this.restartLimit.restartCount = 0;
            this.restartLimit.restartLast = new Date().getTime();
            this.restartLimit.restartTime = new Date().toISOString();
            this.restartLimit.day = actualWeek;
        }

        ++this.restartLimit.restartCount;
        await this.setRestartCount();

        if (this.restartLimit.restartCount > this.restartLimit.restartLimit) {
            this.log.warn(`The restart limit of ${this.restartLimit.restartLimit} per day has been reached.`);
            return;
        }

        // 5. Load language & enums, and start MQTT
        this.mqtt = new HttpsSyncMqtt(this);
        const obj = await this.getForeignObjectAsync("system.config");
        if (obj && obj.common && obj.common.language) {
            try {
                this.lang = obj.common.language === this.lang ? this.lang : obj.common.language;
            } catch (e) {
                this.log.error(`Cannot load language ${e}`);
            }
        }

        const isEnum = await this.getEnumsLoad();
        if (isEnum) {
            await this.setState("info.connection", true, true);
            this.mqtt.on("mqtt_payload", (topic, data) => this.onHttpsSyncMessage(topic, data));
            this.mqtt.on("error", (text, data) => this.onHttpsSyncError(text, data));
            this.mqtt.on("mqtt_connect", text => this.onHttpsSyncConnect(text));
            this.mqtt.on("mqtt_close", text => this.onHttpsSyncClose(text));
            this.mqtt.on("mqtt_offline", text => this.onHttpsSyncOffline(text));
            this.mqtt.on("mqtt_reconnect", text => this.onHttpsSyncReconnect(text));

            if (await this.checkNetworkStatus()) {
                this.mqtt.startconnectMqtt();
            } else {
                this.log.warn("MQTT start delayed due to active network offline block.");
            }
        }
        //this.subscribeStates("*");
    }

    /**
     * Is called when adapter shuts down - callback has to be called under any circumstances!
     *
     * @param {() => void} callback - Callback function
     */
    onUnload(callback) {
        try {
            this.stopAdapter = true;
            this.setState("info.connection", false, true);
            this.setState("state.mqtt_connection", false, true);
            if (this.debounceTimer) {
                this.clearTimeout(this.debounceTimer);
            }
            if (this.maxWaitTimer) {
                this.clearTimeout(this.maxWaitTimer);
            }
            if (this.mqtt) {
                this.mqtt.stop();
            }
            if (this.networkUnblockTimer) {
                this.clearTimeout(this.networkUnblockTimer);
                this.networkUnblockTimer = null;
            }
            if (this.midnightResetTimer) {
                this.clearTimeout(this.midnightResetTimer);
                this.midnightResetTimer = null;
            }
            callback();
        } catch (error) {
            this.log.error(`Error during unloading: ${error.message}`);
            callback();
        }
    }

    /**
     * Is called if a subscribed object changes
     *
     * @param {string} id
     * @param {any} obj
     */
    onObjectChange(id, obj) {
        if (obj) {
            this.log.debug(`object ${id} changed: ${JSON.stringify(obj)}`);
            if (
                this.enum_object[id] &&
                obj &&
                typeof obj.common === "object" &&
                typeof obj.common.members === "object"
            ) {
                if (obj.common.members.length > this.enum_object[id].length) {
                    // more member
                    for (const objectId of obj.common.members) {
                        if (!this.enum_object[id].includes(objectId)) {
                            if (!this.enum_states[objectId]) {
                                this.changeMoreMember(id, objectId);
                            } else {
                                this.log.info(`1. Object ${objectId} exist in enum ${this.enum_states[objectId].enum}`);
                                if (this.double[objectId]) {
                                    ++this.double[objectId];
                                } else {
                                    this.double[objectId] = 1;
                                }
                            }
                        }
                    }
                } else {
                    for (const objectId of this.enum_object[id]) {
                        if (!obj.common.members.includes(objectId)) {
                            if (this.double[objectId] === 1) {
                                this.log.debug(`Delete double object`);
                                delete this.double[objectId];
                            } else if (typeof this.double[objectId] === "number" && this.double[objectId] > 1) {
                                --this.double[objectId];
                            } else {
                                this.changeFewerMember(id, objectId);
                            }
                        }
                    }
                }
            }
        } else {
            this.log.warn(`object ${id} deleted! Please delete ${id} in the innstance settings!`);
            if (
                obj &&
                typeof obj.common === "object" &&
                typeof obj.common.members === "object" &&
                obj.common.members.length > 0
            ) {
                const delete_obj = [];
                for (const member of obj.common.members) {
                    if (this.enum_states[member]) {
                        this.enum_states[member].is_active = 0;
                        delete_obj.push(this.enum_states[member]);
                    }
                }
                this.sendEncrypted(delete_obj);
            }
        }
    }

    /**
     * Is called if a subscribed state changes
     *
     * @param {string} id - State ID
     * @param {ioBroker.State | null | undefined} state - State object
     */
    onStateChange(id, state) {
        if (!state || !this.enum_states[id] || this.stopAdapter) {
            return;
        }
        if (this.enum_states[id].val != state.val) {
            this.saveEvents(id, state);
        }
    }

    /**
     * Some message was sent to this instance over message box. Used by email, pushover, text2speech, ...
     * Using this method requires "common.messagebox" property to be set to true in io-package.json
     *
     * @param {ioBroker.Message} obj
     */
    async onMessage(obj) {
        this.log.debug(JSON.stringify(obj));
        if (typeof obj === "object" && obj.message) {
            if (obj.command === "getEnumList") {
                try {
                    const enum_array = [];
                    const enums = await this.getEnumsAsync();
                    for (const enum_single in enums) {
                        for (const enum_key in enums[enum_single]) {
                            const name =
                                typeof enums[enum_single][enum_key].common.name === "object"
                                    ? enums[enum_single][enum_key].common.name[this.lang]
                                    : enums[enum_single][enum_key].common.name;
                            enum_array.push({ label: `${enum_single} - ${name}`, value: enum_key });
                        }
                    }
                    if (enum_array && Object.keys(enum_array).length > 0) {
                        enum_array.sort((a, b) => (a.label > b.label ? 1 : b.label > a.label ? -1 : 0));
                        this.sendTo(obj.from, obj.command, enum_array, obj.callback);
                    } else {
                        this.sendTo(obj.from, obj.command, [], obj.callback);
                    }
                } catch (e) {
                    this.log.error(`onMessage Error: ${e}`);
                    this.sendTo(obj.from, obj.command, [], obj.callback);
                }
            }
        }
    }

    /**
     * Delete member
     *
     * @param {string} id
     * @param {string} objectId
     */
    changeFewerMember(id, objectId) {
        let new_array = [];
        new_array.push(this.enum_states[objectId]);
        this.sendEncrypted(new_array);
        delete this.enum_states[objectId];
        new_array = [];
        const adapter = objectId.split(".").slice(0, 2).join(".");
        for (const member of this.ada_subscribe[adapter]) {
            if (member != objectId) {
                new_array.push(member);
            }
        }
        this.ada_subscribe[adapter] = new_array;
        if (this.ada_subscribe[adapter].length < 49) {
            this.unsubscribeForeignStates(objectId);
        }
    }

    /**
     * Add new member
     *
     * @param {string} id
     * @param {string} objectId
     */
    async changeMoreMember(id, objectId) {
        const send_obj = [];
        const obj_check = await this.getForeignObjectAsync(objectId);
        if (obj_check) {
            const state = await this.getForeignStateAsync(objectId);
            if (state) {
                const adapter = objectId.split(".").slice(0, 2).join(".");
                const name =
                    typeof obj_check.common.name === "object"
                        ? obj_check.common.name[this.lang]
                        : obj_check.common.name;
                const data = {
                    objectId: objectId,
                    adapter: adapter,
                    enum_name: id,
                    val: state.val,
                    describable: obj_check.common.write,
                    readable: obj_check.common.read,
                    ts: state.ts,
                    ack: state.ack,
                    is_active: 1,
                    type: obj_check.common.type,
                    role: obj_check.common.role,
                    name: name,
                };
                if (!this.ada_subscribe[adapter]) {
                    this.ada_subscribe[adapter] = [];
                }
                this.ada_subscribe[adapter].push(objectId);
                send_obj.push(data);
                this.enum_states[objectId] = data;
                this.sendEncrypted(send_obj);
                if (this.ada_subscribe[adapter].length == 50) {
                    for (const unsub_obj of this.ada_subscribe[adapter]) {
                        await this.unsubscribeForeignStatesAsync(unsub_obj);
                    }
                    await this.subscribeForeignStatesAsync(`${adapter}.*`);
                } else {
                    await this.subscribeForeignStatesAsync(objectId);
                }
            } else {
                this.log.warn(`The object ${objectId} has a value of null.`);
            }
        } else {
            this.log.warn(`The object ${objectId} does not exist.`);
        }
    }

    /**
     * Store events and send them after 5 seconds
     *
     * @param {string} id - State ID
     * @param {ioBroker.State | null | undefined} state - State object
     */
    saveEvents(id, state) {
        if (!state) {
            return;
        }
        const adapterInstance = id.split(".").slice(0, 2).join(".");

        this.eventBuffer.set(id, {
            objectId: id,
            adapter: adapterInstance,
            enum_name: this.enum_states[id].enum_name,
            val: state.val,
            describable: this.enum_states[id].val.write,
            readable: this.enum_states[id].val.read,
            ts: state.ts,
            ack: state.ack,
            is_active: this.enum_states[id].active,
            type: this.enum_states[id].type,
            role: this.enum_states[id].role,
            name: this.enum_states[id].name,
        });

        if (this.debounceTimer) {
            this.clearTimeout(this.debounceTimer);
        }
        this.debounceTimer = this.setTimeout(() => {
            this.flushEvents();
        }, this.DEBOUNCE_MS);

        if (!this.maxWaitTimer) {
            this.maxWaitTimer = this.setTimeout(() => {
                this.flushEvents();
            }, this.MAX_WAIT_MS);
        }
    }

    async flushEvents() {
        if (this.debounceTimer) {
            this.clearTimeout(this.debounceTimer);
            this.debounceTimer = null;
        }
        if (this.maxWaitTimer) {
            this.clearTimeout(this.maxWaitTimer);
            this.maxWaitTimer = null;
        }

        if (this.eventBuffer.size === 0) {
            return;
        }

        const payload = Array.from(this.eventBuffer.values());
        this.eventBuffer.clear();

        this.log.debug(`Send batch with ${payload.length} Events: ${JSON.stringify(payload)}`);

        this.sendEncrypted(payload);
    }

    /**
     * Load Enums
     */
    async getEnumsLoad() {
        if (!Array.isArray(this.config.enums)) {
            this.log.warn(`Cannot found enum object!!`);
            return false;
        }
        this.log.debug(JSON.stringify(this.config.enums));
        if (typeof this.config.enums !== "object" || this.config.enums.length == 0) {
            this.log.warn(`No enums created!!`);
            return false;
        }
        const enums = this.config.enums;
        let all_states = [];
        for (const enum_single of enums) {
            this.log.debug(JSON.stringify(enum_single));
            if (enum_single.active_enum) {
                this.enum_object[enum_single.enum_name] = [];
                this.subscribeForeignObjects(enum_single.enum_name);
                const enum_obj = await this.getForeignObjectAsync(enum_single.enum_name);
                this.log.debug(JSON.stringify(enum_obj));
                if (
                    enum_obj &&
                    enum_obj.type === "enum" &&
                    enum_obj.common &&
                    Array.isArray(enum_obj.common.members) &&
                    enum_obj.common.members.length > 0
                ) {
                    this.enum_object[enum_single.enum_name] = enum_obj.common.members;
                    for (const objectId of enum_obj.common.members) {
                        const obj = await this.getForeignObjectAsync(objectId);
                        if (obj && obj.type === "state" && obj.common) {
                            const state = await this.getForeignStateAsync(objectId);
                            if (state) {
                                const adapter = objectId.split(".").slice(0, 2).join(".");
                                if (!this.ada_subscribe[adapter]) {
                                    this.ada_subscribe[adapter] = [];
                                }
                                const name =
                                    typeof obj.common.name === "object" && obj.common.name !== null
                                        ? obj.common.name[this.lang] || obj.common.name.en
                                        : obj.common.name;
                                const data = {
                                    objectId: objectId,
                                    adapter: adapter,
                                    enum_name: enum_single.enum_name,
                                    val: state.val,
                                    describable: obj.common.write,
                                    readable: obj.common.read,
                                    ts: state.ts,
                                    ack: state.ack,
                                    is_active: 1,
                                    type: obj.common.type,
                                    role: obj.common.role,
                                    name: name,
                                };

                                if (!this.enum_states[objectId]) {
                                    this.ada_subscribe[adapter].push(objectId);
                                    all_states.push(data);
                                    this.enum_states[objectId] = data;
                                } else {
                                    if (!this.double[objectId]) {
                                        this.double[objectId] = 1;
                                    } else {
                                        ++this.double[objectId];
                                    }
                                    this.log.info(
                                        `Object ${objectId} exist in enum ${this.enum_states[objectId].enum}`,
                                    );
                                }
                            } else {
                                this.log.warn(`The object ${objectId} has a value of null.`);
                            }
                        } else {
                            this.log.warn(`The object ${objectId} does not exist.`);
                        }
                    }
                } else {
                    this.log.debug(`Enum ${JSON.stringify(enum_single)} have no members.`);
                }
            } else {
                this.log.debug(`Enum ${JSON.stringify(enum_single)} is disabled.`);
            }
        }
        if (Object.keys(this.enum_states).length > 0) {
            this.log.debug(JSON.stringify(all_states));
            for (const count in this.ada_subscribe) {
                if (this.ada_subscribe[count].length > 49) {
                    this.log.debug(`Subscribed all states from ${count}`);
                    this.subscribeForeignStates(`${count}.*`);
                } else {
                    for (const subs of this.ada_subscribe[count]) {
                        this.log.debug(`State ${subs} is being subscribed to`);
                        this.subscribeForeignStates(subs);
                    }
                }
            }
            this.sendEncrypted(all_states);
            return true;
        }
        return false;
    }

    /**
     * @param {string} topic
     * @param {any} data
     */
    async onHttpsSyncMessage(topic, data) {
        await this.resetNetworkOfflineCount();

        if (topic == "device/in" && data && data.cmd == 3 && data.data && data.data.objectId) {
            if (this.enum_states[data.data.objectId]) {
                const obj_data = this.enum_states[data.data.objectId];
                if (obj_data.describable) {
                    const type = typeof data.data.val;
                    if (obj_data.type == type) {
                        await this.setForeignStateAsync(data.data.objectId, { val: data.data.val, ack: false });
                    } else {
                        this.log.warn(`Data types are different. Type MQTT ${type} - iob object ${obj_data.type}`);
                    }
                } else {
                    this.log.info(`Object ${data.data.objectId} is not describable!`);
                }
            } else {
                this.log.info(`Object ${data.data.objectId} unknown`);
            }
        } else {
            this.log.debug(`Topic ${topic} or ${JSON.stringify(data)} unknown`);
        }
    }

    /**
     * @param {string} text
     * @param {any} data
     */
    async onHttpsSyncError(text, data) {
        this.log.debug(`${text}: ${data?.message || data}`);
        this.setMqttConnection(false);

        if (data) {
            await this.errorHandler(data);
            if (!(await this.checkNetworkStatus()) && this.mqtt) {
                this.log.warn("Stopping MQTT client during 1-hour network offline block.");
                this.mqtt.stop();
            }
        }
    }

    /**
     * @param {string} text
     */
    async onHttpsSyncConnect(text) {
        this.log.debug(text);
        this.setMqttConnection(true);
        await this.resetNetworkOfflineCount();
    }
    /**
     * @param {string} text
     */
    onHttpsSyncClose(text) {
        this.log.debug(text);
        this.setMqttConnection(false);
    }

    /**
     * @param {string} text
     */
    onHttpsSyncOffline(text) {
        this.log.debug(text);
        this.setMqttConnection(false);
    }

    /**
     * @param {string} text
     */
    onHttpsSyncReconnect(text) {
        this.log.debug(text);
    }

    /**
     * @param {boolean} val
     */
    setMqttConnection(val) {
        this.setState(`state.mqtt_connection`, { val: val, ack: true });
    }

    async resetNetworkOfflineCount() {
        if (this.networkUnblockTimer) {
            this.clearTimeout(this.networkUnblockTimer);
            this.networkUnblockTimer = null;
        }

        if (this.networkOfflineState.count > 0 || this.networkOfflineState.blockedUntil > 0) {
            this.log.debug("Network connection restored – resetting offline counter.");
            this.networkOfflineState.count = 0;
            this.networkOfflineState.blockedUntil = 0;
            await this.saveNetworkOfflineState();
        }
    }

    /**
     * Returns the stored device ID or generates a new UUID once
     */
    getDeviceId() {
        if (!this.authState.deviceId) {
            this.authState.deviceId = crypto.randomUUID();
            this.log.debug(`Generated new device ID: ${this.authState.deviceId}`);
        }
        return this.authState.deviceId;
    }

    /**
     * Provides a human-readable device name (e.g., from the adapter configuration or instance name)
     */
    getDeviceName() {
        return `ioBroker (${this.namespace})`;
    }

    /**
     * Performs the initial login using the API key
     */
    async loginWithApiKey() {
        this.log.debug("Perform initial login using API key...");

        const response = await fetch(this.config.login_url, {
            method: "POST",
            headers: {
                Authorization: `Bearer ${this.config.apikey}`,
                "Content-Type": "application/json",
            },
            body: JSON.stringify({
                device_id: this.getDeviceId(),
                device_name: this.getDeviceName(),
            }),
            signal: AbortSignal.timeout(20000),
        });

        if (!response.ok) {
            throw new Error(`Login failed (HTTP ${response.status}): ${await response.text()}`);
        }

        const data = await response.json();
        await this.updateAuthState(data);
        this.log.debug("Login successful, tokens saved.");
    }

    /**
     * Renews the access token using the refresh token
     */
    async refreshAccessToken() {
        if (!this.authState.refreshToken) {
            return await this.loginWithApiKey();
        }

        this.log.debug("Renew access token via refresh token...");

        const response = await fetch(this.config.login_url, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
            },
            body: JSON.stringify({
                refresh_token: this.authState.refreshToken,
                device_id: this.getDeviceId(),
                device_name: this.getDeviceName(),
            }),
            signal: AbortSignal.timeout(20000),
        });

        if (!response.ok) {
            this.log.debug("Refresh token expired, invalid or reused. Falling back to API key login...");
            return await this.loginWithApiKey();
        }

        const data = await response.json();
        await this.updateAuthState(data);
        this.log.debug("Token successfully renewed.");
    }

    /**
     * Stores the received token data and calculates the expiration time
     *
     * @param {any} data
     */
    async updateAuthState(data) {
        this.authState.deviceId = this.getDeviceId();
        this.authState.accessToken = data.token;
        this.authState.refreshToken = data.refresh_token;
        const bufferSeconds = 60;
        this.authState.expiresAt = Date.now() + (data.expires_in - bufferSeconds) * 1000;

        await this.setState(`${this.namespace}.state.session`, {
            val: this.encrypt(JSON.stringify(this.authState)),
            ack: true,
        });
    }

    /**
     * Ensure that a valid access token is present
     */
    async ensureValidToken() {
        if (!this.authState.accessToken) {
            await this.loginWithApiKey();
        } else if (Date.now() >= this.authState.expiresAt) {
            await this.refreshAccessToken();
        }
        return this.authState.accessToken;
    }

    /**
     * Send encrypt data
     *
     * @param {any} itemsArray
     */
    async sendEncrypted(itemsArray) {
        if (!(await this.canSendRequests())) {
            return;
        }
        try {
            let token = await this.ensureValidToken();
            const deviceId = this.getDeviceId();
            const encryptedBody = JSON.stringify(this.encryptPayload(itemsArray));

            let response = await fetch(this.config.states_url, {
                method: "POST",
                headers: {
                    Authorization: `Bearer ${token}`,
                    "X-Device-ID": deviceId,
                    "Content-Type": "application/json",
                },
                body: encryptedBody,
                signal: AbortSignal.timeout(20000),
            });

            if (response.status === 401) {
                this.log.warn("Server reports 401 Unauthorized. Attempting token refresh and retry...");
                await this.refreshAccessToken();
                token = this.authState.accessToken;

                response = await fetch(this.config.states_url, {
                    method: "POST",
                    headers: {
                        Authorization: `Bearer ${token}`,
                        "X-Device-ID": deviceId,
                        "Content-Type": "application/json",
                    },
                    body: encryptedBody,
                    signal: AbortSignal.timeout(20000),
                });
            }

            const result = await response.json();

            if (!response.ok) {
                this.log.debug(`Error sending the states (HTTP ${response.status}): ${JSON.stringify(result)}`);
                ++this.requestErrorLimit.requestErrorCount;
            } else {
                const sentCount =
                    typeof result === "object" &&
                    result !== null &&
                    "count" in result &&
                    typeof result.count === "number"
                        ? result.count
                        : itemsArray.length;
                this.log.debug(`Successfully synchronized: ${sentCount} entries processed.`);
                this.requestErrorLimit.requestErrorCount = 0;
                await this.updateLastSyncState(sentCount);
                if (this.networkOfflineState.count > 0) {
                    this.networkOfflineState.count = 0;
                    await this.saveNetworkOfflineState();
                }
            }
        } catch (error) {
            await this.errorHandler(error);
        }
        await this.setRequestErrorCount();
    }

    /**
     * Send encrypt data and response encrypt data
     *
     * @param {any} itemsArray
     */
    async sendEncryptedAndDecrypted(itemsArray) {
        if (!(await this.canSendRequests())) {
            return;
        }
        try {
            let token = await this.ensureValidToken();
            const deviceId = this.getDeviceId();
            const encryptedBody = JSON.stringify(this.encryptPayload(itemsArray));

            let response = await fetch(this.config.states_url, {
                method: "POST",
                headers: {
                    Authorization: `Bearer ${token}`,
                    "X-Device-ID": deviceId,
                    "Content-Type": "application/json",
                },
                body: encryptedBody,
                signal: AbortSignal.timeout(20000),
            });

            if (response.status === 401) {
                this.log.warn("Server reports 401 Unauthorized. Attempting token refresh and retry...");
                await this.refreshAccessToken();
                token = this.authState.accessToken;

                response = await fetch(this.config.states_url, {
                    method: "POST",
                    headers: {
                        Authorization: `Bearer ${token}`,
                        "X-Device-ID": deviceId,
                        "Content-Type": "application/json",
                    },
                    body: encryptedBody,
                    signal: AbortSignal.timeout(20000),
                });
            }

            const result = await response.json();

            const isEncrypted =
                typeof result === "object" &&
                result !== null &&
                "iv" in result &&
                "tag" in result &&
                "ciphertext" in result &&
                Boolean(result.iv && result.tag && result.ciphertext);

            const payload = isEncrypted ? this.decryptPayload(result) : result;

            if (!response.ok) {
                ++this.requestErrorLimit.requestErrorCount;
                this.log.debug(`Error sending the states (HTTP ${response.status}): ${JSON.stringify(payload)}`);
                await this.setRequestErrorCount();
                return;
            }
            if (this.networkOfflineState.count > 0) {
                this.networkOfflineState.count = 0;
                await this.saveNetworkOfflineState();
            }
            const sentCount =
                typeof result === "object" && result !== null && "count" in result && typeof result.count === "number"
                    ? result.count
                    : itemsArray.length;
            await this.updateLastSyncState(sentCount);
            this.log.debug(`Server response: ${JSON.stringify(payload)}`);
            this.log.debug(`Successfully synchronized: ${payload.count ?? 0} Entries processed.`);
            this.requestErrorLimit.requestErrorCount = 0;
        } catch (error) {
            await this.errorHandler(error);
        }
        await this.setRequestErrorCount();
    }

    /**
     * Checks all active limits (daily error limit and temporary network offline block).
     *
     * @returns {Promise<boolean>} true if requests are allowed; false if any block is active.
     */
    async canSendRequests() {
        return (await this.checkRequestErrorLimt()) && (await this.checkNetworkStatus());
    }

    /**
     * Checks whether the daily request error limit has been reached and resets it on a new day.
     *
     * @returns {Promise<boolean>} true if requests are allowed; false if blocked.
     */
    async checkRequestErrorLimt() {
        const diffTime = new Date().getTime() - this.requestErrorLimit.requestErrorLast;
        const actualWeek = this.getWeek();

        if (diffTime > 24 * 60 * 1000 * 60 || this.requestErrorLimit.day != actualWeek) {
            this.requestErrorLimit.requestErrorCount = 0;
            this.requestErrorLimit.requestErrorLast = new Date().getTime();
            this.requestErrorLimit.requestErrorTime = new Date().toISOString();
            this.requestErrorLimit.day = actualWeek;
            await this.setRequestErrorCount();
        }

        if (this.requestErrorLimit.requestErrorCount > this.requestErrorLimit.requestErrorLimit) {
            this.log.warn(
                `The request error limit of ${this.requestErrorLimit.requestErrorLimit} per day has been reached.`,
            );
            return false;
        }

        return true;
    }

    scheduleNetworkUnblock() {
        if (this.networkUnblockTimer) {
            this.clearTimeout(this.networkUnblockTimer);
            this.networkUnblockTimer = null;
        }

        const remainingMs = this.networkOfflineState.blockedUntil - Date.now();
        if (remainingMs > 0) {
            this.log.debug(`Scheduled network unblock check in ${Math.ceil(remainingMs / 1000)} seconds.`);
            this.networkUnblockTimer = this.setTimeout(async () => {
                this.networkUnblockTimer = null;
                await this.checkNetworkStatus();
            }, remainingMs + 1000);
        }
    }

    getWeek() {
        const d = new Date();
        const day = d.getDay();
        d.setDate(d.getDate() + 4 - (day || 7));
        const week = Math.ceil(((d.getTime() - new Date(d.getFullYear(), 0, 1).getTime()) / 86400000 + 1) / 7);
        return `${week}-${day}`;
    }

    /**
     * Error handling
     *
     * @param {any} error
     */
    async errorHandler(error) {
        if (this.isNetworkOfflineError(error)) {
            ++this.networkOfflineState.count;
            this.log.debug(
                `No internet connection or timeout (${error.cause?.code || error.name}) – Offline counter: ${this.networkOfflineState.count}/${this.networkOfflineState.limit}`,
            );

            if (
                this.networkOfflineState.count >= this.networkOfflineState.limit &&
                this.networkOfflineState.blockedUntil === 0
            ) {
                const oneHourInMs = 60 * 60 * 1000;
                this.networkOfflineState.blockedUntil = Date.now() + oneHourInMs;
                this.log.warn(
                    `Network offline limit (${this.networkOfflineState.limit}) reached. Pausing requests for 1 hour.`,
                );
                this.scheduleNetworkUnblock();
            }
            await this.saveNetworkOfflineState();
            return;
        }

        ++this.requestErrorLimit.requestErrorCount;
        if (error.cause) {
            this.log.error(`Error cause: ${error.cause}`);
        }
        if (error.name === "TimeoutError") {
            this.log.warn("Timeout: The server did not respond within 10 seconds.");
        } else {
            this.log.debug(`Network or script error: ${error.message}`);
        }
    }

    /**
     * Check whether the error was caused by a lack of internet access or a forced disconnection.
     *
     * @param {any} error
     * @returns {boolean} Return true for no internet connection
     */
    isNetworkOfflineError(error) {
        if (!error) {
            return false;
        }
        if (error.name === "TimeoutError" || error.name === "AbortError") {
            return true;
        }
        const offlineCodes = [
            "ENOTFOUND",
            "EAI_AGAIN",
            "ENETUNREACH",
            "EHOSTUNREACH",
            "ECONNRESET",
            "ETIMEDOUT",
            "UND_ERR_CONNECT_TIMEOUT",
        ];
        const code = error.cause?.code || error.code;
        return offlineCodes.includes(code);
    }

    /**
     * Check whether the network is temporarily blocked due to an excessive number of offline errors.
     *
     * @returns {Promise<boolean>} true if requests are allowed; false if blocked.
     */
    async checkNetworkStatus() {
        const now = Date.now();

        if (this.networkOfflineState.blockedUntil !== 0 && this.networkOfflineState.blockedUntil <= now) {
            this.log.info("1-hour network offline block expired. Resuming requests.");
            this.networkOfflineState.count = 0;
            this.networkOfflineState.blockedUntil = 0;
            await this.saveNetworkOfflineState();

            if (this.mqtt && !this.mqtt.mqttClient) {
                await this.mqtt.startconnectMqtt();
            }

            return true;
        }

        if (this.networkOfflineState.blockedUntil > now) {
            const remainingMinutes = Math.ceil((this.networkOfflineState.blockedUntil - now) / 60000);
            this.log.debug(`Network requests paused due to offline errors. Remaining time: ${remainingMinutes} min.`);
            return false;
        }

        return true;
    }

    async setRestartCount() {
        const isRestartBlocked = this.restartLimit.restartCount > this.restartLimit.restartLimit;

        await this.setState("state.restartLimit", {
            val: JSON.stringify(this.restartLimit),
            ack: true,
        });
        await this.setState("state.restartBlocked", {
            val: isRestartBlocked,
            ack: true,
        });
    }

    async setRequestErrorCount() {
        const isErrorBlocked = this.requestErrorLimit.requestErrorCount > this.requestErrorLimit.requestErrorLimit;

        await this.setState("state.requestErrorLimit", {
            val: JSON.stringify(this.requestErrorLimit),
            ack: true,
        });
        await this.setState("state.requestErrorBlocked", {
            val: isErrorBlocked,
            ack: true,
        });
    }

    async saveNetworkOfflineState() {
        const isBlocked = this.networkOfflineState.blockedUntil > Date.now();
        await this.setState(`state.networkOfflineState`, {
            val: JSON.stringify(this.networkOfflineState),
            ack: true,
        });
        await this.setState("state.networkBlocked", {
            val: isBlocked,
            ack: true,
        });
    }

    async initNetworkOfflineState() {
        const savedState = await this.getStateAsync("state.networkOfflineState");
        if (savedState && savedState.val) {
            try {
                const parsed = JSON.parse(String(savedState.val));
                this.networkOfflineState = {
                    count: parsed.count || 0,
                    limit: 5,
                    blockedUntil: parsed.blockedUntil || 0,
                };
                this.log.debug(`Loaded network offline state: ${JSON.stringify(this.networkOfflineState)}`);
            } catch (e) {
                this.log.warn(`Could not parse saved networkOfflineState, resetting: ${e.message}`);
            }
        }

        await this.saveNetworkOfflineState();
        await this.setRequestErrorCount();
    }

    /**
     * Saves the count of sent items, request counters, and timestamp to state.lastSync.
     * Resets daily counters automatically on a new day.
     *
     * @param {number} sentCount
     * @param {number} [requestIncrement]
     */
    async updateLastSyncState(sentCount, requestIncrement = 1) {
        const now = new Date();
        const today = now.toLocaleDateString("sv-SE", { timeZone: "Europe/Berlin" });

        let totalCount = 0;
        let requestCount = 0;
        let totalRequests = 0;
        let lastSync = "";

        const currentState = await this.getStateAsync("state.lastSync");

        if (currentState && typeof currentState.val === "string" && currentState.val.startsWith("{")) {
            try {
                const parsed = JSON.parse(currentState.val);
                totalRequests = Number(parsed.totalRequests) || 0;

                // Tageszähler nur übernehmen, wenn der gespeicherte Eintrag von heute stammt
                if (parsed.day === today) {
                    totalCount = Number(parsed.totalCount) || 0;
                    requestCount = Number(parsed.requestCount) || 0;
                    lastSync = parsed.lastSync || "";
                }
            } catch {
                // Parse-Fehler ignorieren und bei 0 starten
            }
        }

        const payload = {
            count: sentCount,
            totalCount: totalCount + sentCount,
            requestCount: requestCount + requestIncrement,
            totalRequests: totalRequests + requestIncrement,
            lastSync: requestIncrement > 0 ? now.toLocaleString("de-DE", { timeZone: "Europe/Berlin" }) : lastSync,
            day: today,
        };

        await this.setState("state.lastSync", {
            val: JSON.stringify(payload),
            ack: true,
        });
    }

    scheduleMidnightSyncReset() {
        if (this.midnightResetTimer) {
            this.clearTimeout(this.midnightResetTimer);
            this.midnightResetTimer = null;
        }

        const now = new Date();
        const nextMidnight = new Date(now.getFullYear(), now.getMonth(), now.getDate() + 1, 0, 0, 2); // 00:00:02 Uhr
        const msUntilMidnight = nextMidnight.getTime() - now.getTime();

        this.midnightResetTimer = this.setTimeout(async () => {
            this.log.debug("Midnight reached – resetting daily sync counter (totalCount).");
            await this.updateLastSyncState(0, 0);
            this.scheduleMidnightSyncReset(); // Timer direkt für die nächste Nacht planen
        }, msUntilMidnight);
    }

    /**
     * AES-256-GCM ENCRYPTION
     *
     * @param {any} dataObject
     */
    encryptPayload(dataObject) {
        const key = Buffer.from(this.config.secretKey, "hex");
        const iv = crypto.randomBytes(12);

        const cipher = crypto.createCipheriv("aes-256-gcm", key, iv);
        const jsonString = JSON.stringify(dataObject);

        let ciphertext = cipher.update(jsonString, "utf8", "base64");
        ciphertext += cipher.final("base64");

        const tag = cipher.getAuthTag();

        return {
            iv: iv.toString("base64"),
            tag: tag.toString("base64"),
            ciphertext: ciphertext,
        };
    }

    /**
     * AES-256-GCM DECRYPTION
     *
     * @param {any} dataObject
     */
    decryptPayload(dataObject) {
        const key = Buffer.from(this.config.secretKey, "hex");
        const iv = Buffer.from(dataObject.iv, "base64");
        const tag = Buffer.from(dataObject.tag, "base64");

        const decipher = crypto.createDecipheriv("aes-256-gcm", key, iv);
        decipher.setAuthTag(tag);

        let decrypted = decipher.update(dataObject.ciphertext, "base64", "utf8");
        decrypted += decipher.final("utf8");

        return JSON.parse(decrypted);
    }
}

if (require.main !== module) {
    // Export the constructor in compact mode
    /**
     * @param {Partial<utils.AdapterOptions>} [options] - Adapter options
     */
    module.exports = options => new HttpsSync(options);
} else {
    // otherwise start the instance directly
    new HttpsSync();
}
