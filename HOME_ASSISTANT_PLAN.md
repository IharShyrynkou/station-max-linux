# Анализ и план внедрения Home Assistant (YNDX-0008 / YNDX-00052 / YNDX-00053)

> **Статус:** План / Исследование (отдельная ветка, в основную конфигурацию изменения пока не вносятся).  
> **Целевые устройства:** Яндекс Станция Макс `YNDX-0008`, `YNDX-00052` (Zigbee), `YNDX-00053` (Zigbee).

---

## 1. Анализ текущей готовности кодовой базы

В `quasar-bridge` уже заложена базовая инфраструктура для интеграции с Home Assistant, однако в текущих конфигурациях она отключена:

1. **Контроллер Home Assistant (MCP):**
   - В `quasar-bridge-patches/cmd/quasar-bridge/main.go` при задании переменной окружения `QUASAR_HOME_MCP_URL` инициализируется `home.Controller` (`engine.Home = hc`) с планировщиком на базе `assistantClient`.
   - В `quasar-bridge-patches/cmd/quasar-bridge/config.go` предусмотрено поле `home_warm_area` для периодического прогрева кэша сущностей HA (`hc.Warm`), а также CLI-флаг `-check-backends` для проверки доступности HA и подсчёта сущностей.
   - В `quasar-bridge-patches/internal/bridge/engine.go` `Engine.Home` обрабатывает маршрут `"home"`.

2. **Маршрутизация (`routing.go` vs текущие конфиги):**
   - В `quasar-bridge-patches/internal/bridge/routing.go` (`DefaultRoutingConfig()`) есть правило `home_devices` (`route: "home"`) и инструкция классификатора для маршрута `"home"`.
   - В `configs/quasar-bridge/config.json` и `configs/quasar-bridge/config.standalone.json` сейчас активно правило `yandex_smart_home` с `"route": "yandex"` и пустым `"home_warm_area": ""`.
   - В `configs/quasar-bridge/runtime.env.example` переменная `QUASAR_HOME_MCP_URL` отсутствует. В результате все голосовые команды умного дома сейчас уходят в облако Яндекса.

3. **Пост-обработка на Android TV:**
   - В `quasar-bridge-patches/cmd/quasar-bridge/tv_common.go` метод `OnSmartHomeCompleted` автоматически закрывает системные диалоги Алисы и возобновляет паузу в SmartTube / плеере после выполнения IoT-запроса.

4. **Обратная интеграция (Станция → Home Assistant):**
   - В компоненте AirPlay 2 (`airplay2/src/shairport/mqtt.c`) уже присутствует логика MQTT autodiscovery для Home Assistant.
   - На самой станции работает `MediaDaemon` (`:4545`), а на сервере/хосте может использоваться `station-bot` и HTTP-эндпоинт `/debug/speak`.

---

## 2. Особенности моделей `YNDX-0008`, `YNDX-00052` и `YNDX-00053`

| Параметр | **YNDX-0008** (2020) | **YNDX-00052** (весна 2023) | **YNDX-00053** (лето 2023) |
|---|---|---|---|
| **SoC / RAM / ОС** | Amlogic S905X2, Mali-G31 MP2, 2 ГБ LPDDR4, Android TV 9 (`arm64-v8a`) | Идентично | Идентично |
| **Прошивки и SELinux offset** | `5000000921` (`0x291352c`) или заводская `20201111` (`0x2a5052c`) | `5000000921` (`0x291352c`) | `5000000921` (`0x291352c`) |
| **Bluetooth** | BLE 4.2 | BLE 4.2 | **BLE 5.0** |
| **Встроенный Zigbee** | **Нет** | **Есть (Zigbee 3.0 NCP по UART)** | **Есть (Zigbee 3.0 NCP по UART)** |

### Ключевые технические ограничения

1. **Встроенный Zigbee на `00052` и `00053` нельзя напрямую отдать в ZHA / Zigbee2MQTT:**
   - Zigbee-радиомодуль (NCP) подключён к SoC по внутреннему UART и управляется проприетарным стеком Яндекса (`io_device` / `iotd` и GPIO `zb-reset` / `zb-boot`).
   - Пробросить этот UART в Home Assistant как стандартный EZSP/Z-Stack координатор без отключения штатных служб Яндекса и перепрошивки/реверса NCP невозможно, и это нарушит работу штатного умного дома Яндекса.
   - **Вывод:** для полноценного локального умного дома в HA нужен **выделенный Zigbee-координатор** (USB-стик CC2652P / EFR32 или LAN-координатор вроде SLZB-06), подключённый к серверу Home Assistant.

2. **Совместимость `YNDX-0008` с прошивкой `20201111`:**
   - `scripts/03_exploit_root.sh` поддерживает обе прошивки (`5000000921` и `20201111`), однако скрипты AirPlay 2 (`airplay2/tools/airplayctl.py`) проверяют модель `YNDX-00052` и билд `5000000921`. Для единообразия парка колонок `0008` рекомендуется перевести на `5000000921`.

3. **Размещение сервисов (External Server vs Standalone):**
   - На колонке всего **2 ГБ RAM**, где уже работают Android TV, `io_device`, `mediaseeker`, AirPlay 2 и (в standalone) `quasar-bridge`.
   - Запускать Home Assistant или Zigbee2MQTT на самой Станции нецелесообразно — HA должен работать на отдельном хосте (mini-PC, Raspberry Pi, NAS).
   - В режиме **Standalone** (`127.0.0.1:8443`) колонка должна иметь прямой доступ по LAN к MCP-порту HA. В режиме **External Server** целесообразно запускать `quasar-bridge` на том же хосте, что и HA.

---

## 3. Поэтапный план внедрения

### Этап 1. Базовая инфраструктура HA и Zigbee-сеть
1. Развернуть **Home Assistant** (HAOS / Docker) на отдельном сервере с фиксированным IP в одной локальной сети со Станциями.
2. Подключить выделенный Zigbee-координатор (USB или LAN/PoE) и поднять **Zigbee2MQTT** (рекомендуется) или **ZHA**.
3. Включить **MCP Server** в Home Assistant (интеграция *Model Context Protocol Server*, HTTP/SSE + Long-Lived Access Token).
4. Навести порядок в именовании комнат и устройств (Areas & Aliases на русском языке), так как `home.Controller` и LLM-планировщик опираются на них при сопоставлении голосовых команд.

### Этап 2. Интеграция `quasar-bridge` ↔ Home Assistant (Голос)
1. Добавить `QUASAR_HOME_MCP_URL` в `runtime.env` (в `/opt/quasar-bridge/` для External-режима или `/data/quasar-bridge/runtime.env` для Standalone).
2. Указать `home_warm_area` в `config.json` / `config.standalone.json` для прогрева кэша сущностей.
3. Проверить связность:
   ```bash
   quasar-bridge -config /opt/quasar-bridge/config.json -check-backends
   ```
   Ожидается: `LLM: ok; Home Assistant: <N> entities`.
4. В `routing.rules` отключить или переработать правило `yandex_smart_home` (`"route": "yandex"`), включив правило `home_devices` (`"route": "home"`).
5. Проверить маршрутизацию без выполнения действий:
   ```bash
   quasar-bridge -config /opt/quasar-bridge/config.json -route "включи свет на кухне"
   ```

### Этап 3. Стратегия для встроенного Zigbee на `YNDX-00052` и `YNDX-00053`
- **Вариант А (Рекомендуемый — полная миграция в HA):**
  - Постепенно перепривязать все Zigbee-устройства со встроенного хаба `00052`/`00053` на координатор Home Assistant (Zigbee2MQTT / ZHA).
  - Обеспечивает единую mesh-сеть, полную локальность, независимость от облака Яндекса и одинаковое поведение на всех моделях (`0008`, `00052`, `00053`).
- **Вариант Б (Гибридный — временное сосуществование):**
  - Устройства, оставленные на встроенном Zigbee в `00052`/`00053`, продолжают обслуживаться через облако Яндекса: в `routing.rules` **выше** общего `home_devices` (`route: "home"`) добавляется точечное правило для их имён/комнат с `route: "yandex"`.
  - Для отображения таких устройств в HA при необходимости можно использовать HACS-интеграцию **Yandex Smart Home** / **Yandex.Station**.

### Этап 4. Станции Макс как управляемые устройства в HA (для `08`, `52`, `53`)
1. **AirPlay 2 через MQTT:** развернуть MQTT-брокер (Mosquitto) в HA и включить MQTT-публикацию в Shairport-Sync (`ya-shairport`), чтобы через `mqtt.c` колонки автоматически появлялись в HA как `media_player`.
2. **Состояние SmartTube / Zona (`MediaDaemon :4545`):** подключить опрос TCP `:4545` (команда `get`) для автоматизаций по состоянию воспроизведения (например, приглушение света при запуске видео).
3. **Локальный TTS:** использовать эндпоинт `/debug/speak` моста или локальный протокол Glagol (`Yandex.Station` HACS) для голосовых уведомлений.
4. **BLE-присутствие:** при использовании BLE-трекинга учитывать, что на `YNDX-00053` установлен **BLE 5.0**, а на `YNDX-0008` и `YNDX-00052` — **BLE 4.2**.

### Этап 5. Верификация
1. `quasar-bridge -config ... -check-backends` подтверждает подключение к LLM и Home Assistant.
2. `quasar-bridge -config ... -route "..."` корректно распределяет фразы между `home`, `smarttube`, `yandex` и `llm`.
3. Голосовая команда *«Алиса, включи свет...»* во время воспроизведения SmartTube выполняет действие в HA, скрывает баннер Алисы (`OnSmartHomeCompleted`) и возобновляет видео.
4. При потере интернета Zigbee2MQTT и локальные автоматизации HA продолжают работать в локальной сети.
