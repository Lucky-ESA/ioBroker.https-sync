"use strict";

import mqtt from "mqtt";
import { EventEmitter } from "node:events";

/**
 * Class HttpsSyncMqtt
 */
export class HttpsSyncMqtt extends EventEmitter {
    /**
     * @param {ioBroker.Adapter} iob iobroker wrapper
     */
    constructor(iob) {
        super();
        this.iob = iob;
        this.log = iob.log;
        this.config = iob.config;
        this.mqttClient = null;
        this.topic = "iobroker/commands";
        this.topic_OUT = "device/out"; // Topic on which the device transmits
        this.topic_IN = "device/in"; // Topic on which the device listens
        this.pingpong = null;
        this.checkpingpong = null;
    }

    /**
     * Start MQTT-Connection
     */
    connectMqtt() {
        const client = mqtt.connect(this.config.mqtt_address, {
            clientId: `iobroker-subscriber-${Math.random().toString(16).slice(2, 8)}`,
            protocolId: "MQTT",
            protocolVersion: 4,
            username: this.config.mqtt_user,
            password: this.config.mqtt_pw,
            keepalive: 60,
            clean: true,
            reconnectPeriod: 5000,
            connectTimeout: 15000,
            rejectUnauthorized: true,
        });
        this.mqttClient = client;

        client.on("connect", () => {
            this.emit("mqtt_connect", `MQTT connect`);
            client.subscribe(this.topic_IN, { qos: 0 }, (err, granted) => {
                if (err) {
                    this.emit("error", `MQTT subscribe ${this.topic_IN}`, err);
                } else {
                    this.log.debug(`MQTT subscribed: ${JSON.stringify(granted)}`);
                    const cmd = {
                        cmd: 0,
                        data: [],
                        tm: new Date().toISOString(),
                        id: 1024 + Math.floor(Math.random() * (65535 - 1025)),
                    };
                    this.log.debug(`MQTT publish: ${this.topic_OUT} - ${JSON.stringify(cmd)}`);
                    client.publish(this.topic_OUT, JSON.stringify(cmd));
                }
            });
        });

        client.on("message", (topic, payload) => {
            this.log.debug(`MQTT Message: ${topic} - ${payload.toString("utf8")}`);
            try {
                const message = JSON.parse(payload.toString("utf8"));
                if (message && message.cmd === 1) {
                    if (this.checkpingpong) {
                        this.iob.clearTimeout(this.checkpingpong);
                        this.checkpingpong = null;
                    }
                    return;
                }
                this.emit("mqtt_payload", topic, message);
            } catch (e) {
                this.emit("error", `MQTT message error`, e);
            }
        });

        client.on("error", err => {
            this.emit("error", `MQTT error`, err);
        });

        client.on("close", () => {
            this.emit("mqtt_close", `MQTT closed`);
        });

        client.on("offline", () => {
            this.emit("mqtt_offline", `MQTT offline`);
        });

        client.on("reconnect", () => {
            this.emit("mqtt_reconnect", `MQTT reconnect`);
        });
    }

    /**
     * Start MQTT connecion
     */
    async startconnectMqtt() {
        if (this.mqttClient) {
            await this.mqttClient.endAsync(true);
        }
        this.log.debug("Connecting to MQTT broker...");
        this.connectMqtt();
        this.startPingPong();
    }

    /**
     * Start connecion check -> Ping Pong
     */
    startPingPong() {
        if (this.pingpong) {
            this.iob.clearInterval(this.pingpong);
        }
        this.pingpong = this.iob.setInterval(
            () => {
                const cmd = {
                    cmd: 0,
                    data: [],
                    tm: new Date().toISOString(),
                    id: 1024 + Math.floor(Math.random() * (65535 - 1025)),
                };
                if (this.mqttClient) {
                    this.mqttClient.publish(this.topic_OUT, JSON.stringify(cmd));
                    this.checkPingPong();
                } else {
                    this.iob.clearInterval(this.pingpong);
                    this.pingpong = null;
                    this.mqttClient = null;
                }
            },
            60 * 60 * 1000,
        );
    }

    /**
     * Check Ping Pong Response
     */
    checkPingPong() {
        this.checkpingpong = this.iob.setTimeout(() => {
            this.log.error(`MQTT server is not responding`);
            this.stop();
        }, 60 * 1000);
    }

    /**
     * Stop MQTT-Connection
     */
    stop() {
        if (this.mqttClient) {
            this.mqttClient.end(true);
            this.mqttClient = null;
        }
        if (this.pingpong) {
            this.iob.clearInterval(this.pingpong);
            this.pingpong = null;
        }
        if (this.checkpingpong) {
            this.iob.clearTimeout(this.checkpingpong);
            this.checkpingpong = null;
        }
    }
}
