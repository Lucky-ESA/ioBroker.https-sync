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
        this.devicesInterval = null;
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
        if (typeof this.config.name !== "string" || this.config.name == "") {
            this.log.warn("Name missing!");
            return;
        }
        if (typeof this.config.login_url !== "string" || this.config.login_url == "") {
            this.log.warn("Login URL missing!");
            return;
        }
        if (typeof this.config.states_url !== "string" || this.config.states_url == "") {
            this.log.warn("State URL missing!");
            return;
        }
        if (typeof this.config.device_url !== "string" || this.config.device_url == "") {
            this.log.warn("Device URL missing!");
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

        // 1. Create objects
        await this.initLimitStates();
        await this.createInfos();

        // 2. Read out stored states
        const session = await this.getStateAsync(`state.session`);
        if (session && session.val != null && typeof session.val === "string" && session.val.length > 10) {
            try {
                this.authState = JSON.parse(this.decrypt(session.val));
                this.log.info(`Use old session data!`);
            } catch (e) {
                this.log.info(`Use new session data! - ${e}`);
            }
        }

        const deviceIdState = await this.getStateAsync("state.deviceId");
        const storedDeviceId = deviceIdState && typeof deviceIdState.val === "string" ? deviceIdState.val.trim() : "";

        if (this.authState.deviceId && storedDeviceId) {
            if (this.authState.deviceId !== storedDeviceId) {
                this.log.warn(
                    `Device ID mismatch: session (${this.authState.deviceId}) != info.deviceId (${storedDeviceId}). Using session ID.`,
                );
                await this.setState("state.deviceId", this.authState.deviceId, true);
            }
        } else if (this.authState.deviceId && !storedDeviceId) {
            await this.setState("state.deviceId", this.authState.deviceId, true);
        } else if (!this.authState.deviceId && storedDeviceId) {
            this.authState.deviceId = storedDeviceId;
            this.log.debug(`Restored device ID from info.deviceId: ${storedDeviceId}`);
        } else {
            this.getDeviceId();
        }

        const errCount = await this.getStateAsync(`state.requestErrorLimit`);
        if (errCount && errCount.val != null && typeof errCount.val === "string" && errCount.val.startsWith("{")) {
            const infoErrCount = JSON.parse(errCount.val);
            if (Object.keys(infoErrCount).length === 5) {
                this.log.info(`Use old requestErrorLimit data!`);
                this.requestErrorLimit = infoErrCount;
            }
        }

        const resCount = await this.getStateAsync(`state.restartLimit`);
        if (resCount && resCount.val != null && typeof resCount.val === "string" && resCount.val.startsWith("{")) {
            const infoCount = JSON.parse(resCount.val);
            if (Object.keys(infoCount).length === 5) {
                this.log.info(`Use old restartLimit data!`);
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
                this.log.info(`Use old networkOfflineState data!`);
            } catch (e) {
                this.log.info(`Could not parse networkOfflineState: ${e.message}`);
            }
        }

        // 3. synchronize stored values
        await this.updateLastSyncState(0, 0); // Checks upon startup whether a new day has begun
        this.scheduleMidnightSyncReset();
        await this.saveNetworkOfflineState();
        await this.setRequestErrorCount();

        // 4. If a 1-hour lockout is still active after a restart -> start the timer
        if (this.networkOfflineState.blockedUntil > Date.now()) {
            this.scheduleNetworkUnblock();
        }

        // 5. Check & increment restart limit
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

        // 6. Load language & enums, and start MQTT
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
        await this.fetchActiveDevices();
        this.subscribeStates("*");
        this.devicesInterval = this.setInterval(
            async () => {
                await this.fetchActiveDevices();
            },
            15 * 60 * 1000,
        );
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
            if (this.devicesInterval) {
                this.clearInterval(this.devicesInterval);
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

        if (!state.ack && id.includes(".devices.") && id.endsWith(".logout") && state.val === true) {
            this.logoutStateChannge(id);
            return;
        }

        const oldVal = this.enum_states[id].val;
        const newVal = state.val;

        const hasChanged =
            typeof oldVal === "object" || typeof newVal === "object"
                ? JSON.stringify(oldVal) !== JSON.stringify(newVal)
                : oldVal !== newVal;

        if (hasChanged) {
            this.enum_states[id].val = newVal;
            this.enum_states[id].ack = state.ack;
            this.enum_states[id].ts = state.ts;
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
    async changeFewerMember(id, objectId) {
        if (!this.enum_states[objectId]) {
            return;
        }

        // Check whether the object still exists in at least one other active enum
        if (this.double[objectId] && this.double[objectId] > 0) {
            --this.double[objectId];
            this.log.debug(`Object ${objectId} was removed from enum ${id}, but still exists in another active enum.`);

            // If the stored enum_name pointed to the removed enum, update it to point to a remaining enum.
            if (this.enum_states[objectId].enum_name === id) {
                for (const [enumName, members] of Object.entries(this.enum_object)) {
                    if (enumName !== id && Array.isArray(members) && members.includes(objectId)) {
                        this.enum_states[objectId].enum_name = enumName;
                        await this.sendEncrypted([this.enum_states[objectId]]);
                        break;
                    }
                }
            }
            return;
        }

        // Object no longer exists in any other enum -> send with is_active: 0 (server will delete it from the DB)
        const deletePayload = [
            {
                ...this.enum_states[objectId],
                is_active: 0,
            },
        ];

        await this.sendEncrypted(deletePayload);
        delete this.enum_states[objectId];
        delete this.double[objectId];

        const adapter = objectId.split(".").slice(0, 2).join(".");
        if (Array.isArray(this.ada_subscribe[adapter])) {
            this.ada_subscribe[adapter] = this.ada_subscribe[adapter].filter(member => member !== objectId);

            if (this.ada_subscribe[adapter].length < 49) {
                await this.unsubscribeForeignStatesAsync(objectId);
            }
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
                    device_name: this.getDeviceName(),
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
     * @param {string} id
     */
    async logoutStateChannge(id) {
        const obj = await this.getObjectAsync(id);
        const rawDeviceId = obj?.native?.raw_device_id;

        if (rawDeviceId) {
            this.log.info(`Logout triggered for device: ${rawDeviceId}`);
            await this.logoutDevice(rawDeviceId);
        } else {
            this.log.warn(`Could not resolve raw_device_id for ${id}`);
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
            device_name: this.getDeviceName(),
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
                                    device_name: this.getDeviceName(),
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
                                        `Object ${objectId} exist in enum ${this.enum_states[objectId].enum_name}`,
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
            this.log.info(`Synchronize ${all_states.length} objects`);
            this.sendEncrypted(all_states);
            return true;
        }
        // Even if no enums are currently active locally, clean up any orphaned server entries!
        await this.syncRemovedEnumStates();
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
        return this.config.name || `iobroker (${this.namespace})`;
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
        await this.setState("state.deviceId", { val: this.authState.deviceId, ack: true });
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
                this.log.info("Server reports 401 Unauthorized. Attempting token refresh and retry...");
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
     * Retrieves active device sessions from devices.php and writes them to ioBroker objects
     */
    async fetchActiveDevices() {
        if (!(await this.canSendRequests())) {
            return;
        }
        try {
            let token = await this.ensureValidToken();
            const deviceId = this.getDeviceId();

            // Derive URL (if devices_url does not exist separately in this.config)
            const devicesUrl = this.config.device_url || this.config.states_url.replace(/[^/]+$/, "devices.php");

            const doRequest = async accessToken => {
                return await fetch(devicesUrl, {
                    method: "GET",
                    headers: {
                        Authorization: `Bearer ${accessToken}`,
                        "X-Device-ID": deviceId,
                        Accept: "application/json",
                    },
                    signal: AbortSignal.timeout(20000),
                });
            };

            let response = await doRequest(token);

            // Automatic token refresh upon 401 (identical to sendEncrypted)
            if (response.status === 401) {
                this.log.warn("Server reports 401 Unauthorized on devices.php. Attempting token refresh...");
                await this.refreshAccessToken();
                token = this.authState.accessToken;
                response = await doRequest(token);
            }

            const result = await response.json();
            this.log.debug(`Response: ${JSON.stringify(result)}`);

            if (
                typeof result !== "object" ||
                result === null ||
                !("devices" in result) ||
                !Array.isArray(result.devices)
            ) {
                this.log.warn("Invalid response format from devices.php: 'devices' array missing.");
                return;
            }

            if (!response.ok) {
                this.log.debug(`Error fetching devices (HTTP ${response.status}): ${JSON.stringify(result)}`);
                ++this.requestErrorLimit.requestErrorCount;
                await this.setRequestErrorCount();
                return;
            }

            if (!result || !Array.isArray(result.devices)) {
                this.log.warn("Invalid response format from devices.php: 'devices' array missing.");
                return;
            }

            this.requestErrorLimit.requestErrorCount = 0;
            const activeIds = new Set();

            // Write each device into the ioBroker object tree under "devices.<device_id>"
            for (const dev of result.devices) {
                const safeId = String(dev.device_id).replace(/[^a-zA-Z0-9_-]/g, "_");
                activeIds.add(safeId);
                const baseId = `devices.${safeId}`;

                await this.setObjectNotExistsAsync(baseId, {
                    type: "channel",
                    common: { name: dev.device_name || safeId },
                    native: {},
                });

                await this.upsertDeviceState(
                    `${baseId}.device_id`,
                    "Device ID",
                    "string",
                    "info.address",
                    String(dev.device_id),
                );
                await this.upsertDeviceState(
                    `${baseId}.device_name`,
                    "Device Name",
                    "string",
                    "info.name",
                    String(dev.device_name || "Unbekannt"),
                );
                await this.upsertDeviceState(
                    `${baseId}.created_at`,
                    "Created At",
                    "number",
                    "date",
                    Number(dev.created_at) * 1000,
                );
                await this.upsertDeviceState(
                    `${baseId}.refresh_expires_at`,
                    "Refresh Token Expires At",
                    "number",
                    "value.time",
                    Number(dev.refresh_expires_at) * 1000,
                );
                await this.upsertDeviceState(
                    `${baseId}.is_used`,
                    "Is Used",
                    "boolean",
                    "indicator",
                    Boolean(Number(dev.is_used)),
                );
                await this.upsertDeviceState(
                    `${baseId}.is_current_device`,
                    "Is Current Device",
                    "boolean",
                    "indicator",
                    Boolean(dev.is_current_device),
                );

                // Create a logout button only for non-personal devices
                const logoutButtonId = `${baseId}.logout`;
                if (!dev.is_current_device) {
                    await this.setObjectNotExistsAsync(logoutButtonId, {
                        type: "state",
                        common: {
                            name: "Logout Device",
                            type: "boolean",
                            role: "button",
                            read: false,
                            write: true,
                        },
                        native: {
                            raw_device_id: String(dev.device_id),
                        },
                    });
                } else {
                    await this.delObjectAsync(logoutButtonId).catch(() => {});
                }
            }

            // Optional: Remove expired/deleted devices from the ioBroker object tree
            await this.cleanupOldDevices(activeIds);

            this.log.debug(`Successfully updated ${result.devices.length} active device sessions.`);
        } catch (error) {
            await this.errorHandler(error);
        }
        await this.setRequestErrorCount();
    }

    /**
     * Creates a device state and updates its value
     *
     * @param {string} id
     * @param {string} name
     * @param {ioBroker.CommonType} type
     * @param {string} role
     * @param {ioBroker.StateValue} val
     */
    async upsertDeviceState(id, name, type, role, val) {
        await this.setObjectNotExistsAsync(id, {
            type: "state",
            common: {
                name,
                type,
                role,
                read: true,
                write: false,
            },
            native: {},
        });
        await this.setState(id, { val, ack: true });
    }

    /**
     * Sends a DELETE request to devices.php to log out a device
     *
     * @param {string} targetDeviceId
     */
    async logoutDevice(targetDeviceId) {
        if (!(await this.canSendRequests())) {
            return;
        }
        try {
            let token = await this.ensureValidToken();
            const currentDeviceId = this.getDeviceId();
            const devicesUrl = this.config.device_url || this.config.states_url.replace(/[^/]+$/, "devices.php");

            const doDelete = async accessToken => {
                return await fetch(devicesUrl, {
                    method: "DELETE",
                    headers: {
                        Authorization: `Bearer ${accessToken}`,
                        "X-Device-ID": currentDeviceId,
                        "Content-Type": "application/json",
                        Accept: "application/json",
                    },
                    body: JSON.stringify({ device_id: targetDeviceId }),
                    signal: AbortSignal.timeout(20000),
                });
            };

            let response = await doDelete(token);

            if (response.status === 401) {
                this.log.warn("Server reports 401 Unauthorized on DELETE. Attempting token refresh...");
                await this.refreshAccessToken();
                token = this.authState.accessToken;
                response = await doDelete(token);
            }

            const result = await response.json();
            const isSuccess =
                typeof result === "object" && result !== null && "success" in result && result.success === true;

            if (!response.ok || !isSuccess) {
                this.log.warn(
                    `Failed to logout device ${targetDeviceId} (HTTP ${response.status}): ${JSON.stringify(result)}`,
                );
                return;
            }

            if (!response.ok || !result.success) {
                this.log.warn(
                    `Failed to logout device ${targetDeviceId} (HTTP ${response.status}): ${JSON.stringify(result)}`,
                );
                return;
            }

            this.log.info(`Successfully logged out remote device: ${targetDeviceId}`);

            // Reload the device list immediately so that the channel disappears from ioBroker
            await this.fetchActiveDevices();
        } catch (error) {
            await this.errorHandler(error);
        }
    }

    /**
     * Deletes device channels that are no longer included in the current API response
     *
     * @param {Set<string>} activeIds
     */
    async cleanupOldDevices(activeIds) {
        const existingChannels = await this.getChannelsOfAsync("devices");
        for (const channel of existingChannels) {
            // channel._id hat das Format "https-sync.0.devices.<safeId>"
            const parts = channel._id.split(".");
            const channelId = parts[parts.length - 1];
            if (!activeIds.has(channelId)) {
                this.log.debug(`Removing expired device channel: ${channelId}`);
                await this.delObjectAsync(`devices.${channelId}`, { recursive: true });
            }
        }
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

                // Only carry over the daily counter if the saved entry is from today
                if (parsed.day === today) {
                    totalCount = Number(parsed.totalCount) || 0;
                    requestCount = Number(parsed.requestCount) || 0;
                    lastSync = parsed.lastSync || "";
                }
            } catch {
                // Ignore parse errors and start at 0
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
        const nextMidnight = new Date(now.getFullYear(), now.getMonth(), now.getDate() + 1, 0, 0, 2); // 00:00:02 Clock
        const msUntilMidnight = nextMidnight.getTime() - now.getTime();

        this.midnightResetTimer = this.setTimeout(async () => {
            this.log.debug("Midnight reached – resetting daily sync counter (totalCount).");
            await this.updateLastSyncState(0, 0);
            this.scheduleMidnightSyncReset(); // Schedule a timer directly for the following night
        }, msUntilMidnight);
    }

    /**
     * Fetches all objectIds from the server, compares them against this.enum_states,
     * and sends back objects that no longer exist, with is_active: 0, to trigger their deletion.
     */
    async syncRemovedEnumStates() {
        if (!(await this.canSendRequests())) {
            return;
        }

        try {
            let token = await this.ensureValidToken();
            const deviceId = this.getDeviceId();

            const doGet = async accessToken => {
                return await fetch(this.config.states_url, {
                    method: "GET",
                    headers: {
                        Authorization: `Bearer ${accessToken}`,
                        "X-Device-ID": deviceId,
                        Accept: "application/json",
                    },
                    signal: AbortSignal.timeout(20000),
                });
            };

            let response = await doGet(token);

            if (response.status === 401) {
                this.log.warn("Server reports 401 Unauthorized on GET states. Attempting token refresh...");
                await this.refreshAccessToken();
                token = this.authState.accessToken;
                response = await doGet(token);
            }

            const result = await response.json();

            if (
                !response.ok ||
                typeof result !== "object" ||
                result === null ||
                !("objectIds" in result) ||
                !Array.isArray(result.objectIds)
            ) {
                this.log.warn(`Error fetching server objectIds (HTTP ${response.status}): ${JSON.stringify(result)}`);
                return;
            }

            // Find all server IDs that are no longer present in the active local enums
            const obsoleteItems = [];
            for (const serverObjectId of result.objectIds) {
                if (typeof serverObjectId === "string" && !this.enum_states[serverObjectId]) {
                    obsoleteItems.push({
                        objectId: serverObjectId,
                        is_active: 0,
                    });
                }
            }

            if (obsoleteItems.length === 0) {
                this.log.debug("No obsolete states found on server. Database is in sync.");
                return;
            }

            this.log.info(`Found ${obsoleteItems.length} obsolete states on server. Sending deactivation/delete...`);

            await this.sendEncrypted(obsoleteItems);
        } catch (error) {
            await this.errorHandler(error);
        }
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
