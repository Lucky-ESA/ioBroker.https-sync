module.exports = {
    async initLimitStates() {
        let common;
        common = {
            name: {
                en: "State",
                de: "Zustand",
                ru: "Состояние",
                pt: "Estado",
                nl: "Staat",
                fr: "État",
                it: "Stato",
                es: "Estado",
                pl: "Państwo",
                uk: "Штат",
                "zh-cn": "状态",
            },
            icon: "img/auth.png",
            desc: "Create by Adapter",
        };
        await this.createDataPoint(`${this.namespace}.state`, common, "channel", null, null, null);

        common = {
            name: {
                en: "Network requests temporarily blocked due to offline errors",
                de: "Netzwerkanfragen wurden aufgrund von Offline-Fehlern vorübergehend blockiert.",
                ru: "Сетевые запросы временно заблокированы из-за ошибок, связанных с подключением к сети.",
                pt: "Solicitações de rede bloqueadas temporariamente devido a erros offline.",
                nl: "Netwerkverzoeken tijdelijk geblokkeerd vanwege offlinefouten.",
                fr: "Les requêtes réseau sont temporairement bloquées en raison d'erreurs hors ligne.",
                it: "Richieste di rete temporaneamente bloccate a causa di errori offline",
                es: "Las solicitudes de red están bloqueadas temporalmente debido a errores sin conexión.",
                pl: "Żądania sieciowe zostały tymczasowo zablokowane z powodu błędów offline",
                uk: "Мережеві запити тимчасово заблоковано через помилки офлайн-режиму",
                "zh-cn": "由于离线错误，网络请求暂时被阻止。",
            },
            type: "boolean",
            role: "indicator.maintenance",
            desc: "Create by Adapter",
            read: true,
            write: false,
            def: false,
        };
        await this.createDataPoint(`${this.namespace}.state.networkBlocked`, common, "state", null, null, null);

        common = {
            name: {
                en: "Adapter startup blocked due to daily restart limit",
                de: "Der Start des Adapters wurde aufgrund des täglichen Neustartlimits blockiert.",
                ru: "Запуск адаптера заблокирован из-за ограничения на количество ежедневных перезагрузок.",
                pt: "A inicialização do adaptador foi bloqueada devido ao limite diário de reinicializações.",
                nl: "Adapterstart geblokkeerd vanwege dagelijkse herstartlimiet",
                fr: "Démarrage de l'adaptateur bloqué en raison de la limite de redémarrage quotidienne",
                it: "Avvio dell'adattatore bloccato a causa del limite di riavvii giornalieri",
                es: "El inicio del adaptador está bloqueado debido al límite de reinicios diarios.",
                pl: "Uruchamianie adaptera zablokowane z powodu dziennego limitu ponownych uruchomień",
                uk: "Запуск адаптера заблоковано через щоденне обмеження кількості перезавантажень",
                "zh-cn": "由于每日重启次数限制，适配器启动被阻止。",
            },
            type: "boolean",
            role: "indicator.maintenance",
            desc: "Create by Adapter",
            read: true,
            write: false,
            def: false,
        };
        await this.createDataPoint(`${this.namespace}.state.restartBlocked`, common, "state", null, null, null);

        common = {
            name: {
                en: "Requests blocked due to daily request error limit",
                de: "Anfragen wurden aufgrund des täglichen Fehlerlimits blockiert.",
                ru: "Запросы блокируются из-за превышения дневного лимита ошибок запросов.",
                pt: "Solicitações bloqueadas devido ao limite diário de erros de solicitação.",
                nl: "Verzoeken geblokkeerd vanwege de dagelijkse limiet voor foutieve verzoeken.",
                fr: "Requêtes bloquées en raison de la limite d'erreurs de requêtes quotidiennes.",
                it: "Richieste bloccate a causa del limite giornaliero di errori di richiesta",
                es: "Solicitudes bloqueadas debido al límite diario de errores en las solicitudes.",
                pl: "Żądania zablokowane z powodu dziennego limitu błędów żądań",
                uk: "Запити заблоковано через щоденний ліміт помилок запитів",
                "zh-cn": "由于每日请求错误次数限制，请求已被阻止。",
            },
            type: "boolean",
            role: "indicator.maintenance",
            desc: "Create by Adapter",
            read: true,
            write: false,
            def: false,
        };
        await this.createDataPoint(`${this.namespace}.state.requestErrorBlocked`, common, "state", null, null, null);

        common = {
            name: {
                en: "Last synchronization info",
                de: "Letzte Synchronisations-Info",
                ru: "Информация о последней синхронизации",
                pt: "Informações da última sincronização",
                nl: "Laatste synchronisatie-info",
                fr: "Informations sur la dernière synchronisation",
                it: "Informazioni sull'ultima sincronizzazione",
                es: "Información de la última sincronización",
                pl: "Informacje o ostatniej synchronizacji",
                uk: "Інформація про останню синхронізацію",
                "zh-cn": "上次同步信息",
            },
            type: "string",
            role: "json",
            desc: "Create by Adapter",
            read: true,
            write: false,
            def: JSON.stringify({
                count: 0,
                totalCount: 0,
                requestCount: 0,
                totalRequests: 0,
                lastSync: "",
                day: "",
            }),
        };
        await this.createDataPoint(`${this.namespace}.state.lastSync`, common, "state", null, null, null);

        common = {
            name: {
                en: "Device ID",
                de: "Geräte-ID",
                ru: "Идентификатор устройства",
                pt: "ID do dispositivo",
                nl: "Apparaat-ID",
                fr: "ID de l'appareil",
                it: "ID dispositivo",
                es: "ID del dispositivo",
                pl: "Identyfikator urządzenia",
                uk: "Ідентифікатор пристрою",
                "zh-cn": "设备 ID",
            },
            type: "string",
            role: "info.uuid",
            desc: "Create by Adapter",
            read: true,
            write: false,
            def: "",
        };
        await this.createDataPoint(`${this.namespace}.state.deviceId`, common, "state", null, null, null);
    },
    async createInfos() {
        let common;

        common = {
            name: {
                en: "Mqtt connection",
                de: "MQTT-Verbindung",
                ru: "MQTT-соединение",
                pt: "Conexão MQTT",
                nl: "MQTT-verbinding",
                fr: "Connexion MQTT",
                it: "Connessione MQTT",
                es: "conexión MQTT",
                pl: "Połączenie MQTT",
                uk: "З'єднання Mqtt",
                "zh-cn": "MQTT 连接",
            },
            desc: "Create by Adapter",
            type: "boolean",
            role: "info.status",
            read: true,
            write: false,
            def: false,
        };
        await this.createDataPoint(`${this.namespace}.state.mqtt_connection`, common, "state", null, null, null);

        common = {
            name: {
                en: "Restart Limit",
                de: "Neustartlimit",
                ru: "Ограничение перезапуска",
                pt: "Limite de reinicialização",
                nl: "Herstartlimiet",
                fr: "Limite de redémarrage",
                it: "Limite di riavvio",
                es: "Límite de reinicio",
                pl: "Limit ponownego uruchomienia",
                uk: "Ліміт перезапуску",
                "zh-cn": "重启限制",
            },
            type: "string",
            role: "json",
            desc: "Create by Adapter",
            read: true,
            write: false,
        };
        await this.createDataPoint(`${this.namespace}.state.restartLimit`, common, "state", null, null, null);

        common = {
            name: {
                en: "HTTPS error limit",
                de: "HTTPS-Fehlerlimit",
                ru: "лимит ошибок HTTPS",
                pt: "limite de erros HTTPS",
                nl: "HTTPS-foutlimiet",
                fr: "limite d'erreur HTTPS",
                it: "limite di errori HTTPS",
                es: "Límite de errores HTTPS",
                pl: "Limit błędów HTTPS",
                uk: "Ліміт помилок HTTPS",
                "zh-cn": "HTTPS 错误限制",
            },
            type: "string",
            role: "json",
            desc: "Create by Adapter",
            read: true,
            write: false,
        };
        await this.createDataPoint(`${this.namespace}.state.requestErrorLimit`, common, "state", null, null, null);

        common = {
            name: {
                en: "Session",
                de: "Sitzung",
                ru: "Сессия",
                pt: "Sessão",
                nl: "Sessie",
                fr: "Séance",
                it: "Seduta",
                es: "Sesión",
                pl: "Sesja",
                uk: "Сесія",
                "zh-cn": "会话",
            },
            type: "string",
            role: "json",
            desc: "Create by Adapter",
            read: true,
            write: false,
        };
        await this.createDataPoint(`${this.namespace}.state.session`, common, "state", null, null, null);

        common = {
            name: {
                en: "Network offline state",
                de: "Netzwerk offline-Status",
                ru: "Состояние сети недоступно",
                pt: "Estado offline da rede",
                nl: "Netwerk offline-status",
                fr: "État du réseau hors ligne",
                it: "Stato offline della rete",
                es: "Estado de red fuera de línea",
                pl: "Stan sieci offline",
                uk: "Стан мережі в автономному режимі",
                "zh-cn": "网络离线状态",
            },
            type: "string",
            role: "json",
            desc: "Create by Adapter",
            read: true,
            write: false,
            def: JSON.stringify({ count: 0, limit: 5, blockedUntil: 0 }),
        };
        await this.createDataPoint(`${this.namespace}.state.networkOfflineState`, common, "state", null, null, null);
    },
    /**
     * @param {string} ident Object
     * @param {any} common Common States
     * @param {"state" | "folder" | "channel" | "device"} types Object Type
     * @param {string | number | boolean | null | undefined} value Set Value
     * @param {boolean | null | undefined} extend Use extend or setObject
     * @param {any} native Object Nativ
     */
    async createDataPoint(ident, common, types, value, extend, native) {
        try {
            const nativvalue = !native ? { native: {} } : { native: native };
            const obj = await this.getObjectAsync(ident);
            if (!obj) {
                await this.setObjectNotExistsAsync(ident, {
                    type: types,
                    common: common,
                    ...nativvalue,
                }).catch(error => {
                    this.log.warn(`createDataPoint: ${error}`);
                });
            } else {
                let ischange = false;
                if (extend) {
                    let countStates = 0;
                    if (obj.common && common && common.states == null && obj.common.states != null) {
                        countStates = 1;
                    }
                    this.log.debug(`countStates: ${countStates}`);
                    if (Object.keys(common).length > Object.keys(obj.common || {}).length - countStates) {
                        ischange = true;
                    } else {
                        for (const key in common) {
                            if (JSON.stringify(obj.common[key]) !== JSON.stringify(common[key])) {
                                ischange = true;
                                break;
                            }
                        }
                    }
                    if (JSON.stringify(obj.type) !== JSON.stringify(types)) {
                        ischange = true;
                    }
                    if (ischange) {
                        this.log.debug(`INFORMATION - Extend common: ${this.namespace}.${ident}`);
                        await this.extendObject(ident, {
                            type: types,
                            common: common,
                            ...nativvalue,
                        });
                    }
                    if (value != null) {
                        await this.setState(ident, value, true);
                    }
                    return;
                }
                if (Object.keys(common).length > Object.keys(obj.common).length) {
                    ischange = true;
                } else {
                    for (const key in common) {
                        if (obj.common[key] == null) {
                            ischange = true;
                            break;
                        } else if (JSON.stringify(obj.common[key]) != JSON.stringify(common[key])) {
                            ischange = true;
                            break;
                        }
                    }
                }
                if (JSON.stringify(obj.type) != JSON.stringify(types)) {
                    ischange = true;
                }
                if (native) {
                    if (Object.keys(obj.native).length == Object.keys(nativvalue.native).length) {
                        for (const key in obj.native) {
                            if (nativvalue.native[key] == null) {
                                ischange = true;
                                delete obj.native;
                                obj.native = native;
                                break;
                            } else if (JSON.stringify(obj.native[key]) != JSON.stringify(nativvalue.native[key])) {
                                ischange = true;
                                obj.native[key] = nativvalue.native[key];
                                break;
                            }
                        }
                    } else {
                        ischange = true;
                    }
                }
                if (ischange) {
                    this.log.debug(`INFORMATION - Change common: ${this.namespace}.${ident}`);
                    delete obj.common;
                    obj.common = common;
                    obj.type = types;
                    await this.setObject(ident, obj);
                }
            }
            if (value != null) {
                await this.setState(ident, value, true);
            }
        } catch (error) {
            if (typeof error === "string") {
                this.log.error(`createDataPoint: ${error}`);
            } else if (error instanceof Error) {
                this.log.error(`createDataPoint: ${error.name}: ${error.message}`);
            }
        }
    },
};
