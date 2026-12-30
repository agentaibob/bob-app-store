# PowerWall 0.1.12

Dashboard off-grid: LiFePO4 4S, BMS JK (BLE), inwerter SINUS PRO ULTRA (Modbus RTU), Tuya.

## Zawartość
- `app/` - serwer i interfejs
- `pi/` - czytniki inwertera i BMS (Raspberry Pi) z usługami systemd
- `config.example.json`, `tuya.env.example` - przykładowa konfiguracja

## Konfiguracja
1. W katalogu danych uzupełnij `config.json` i `tuya.env` według przykładów.
2. W `pi/` zamień `UMBREL_IP` i adres BMS `AA:BB:CC:DD:EE:FF`.
3. W `app/index.html` ustaw `SUN_LAT`, `SUN_LON`.

Skrypty `inv_set.py`, `jk_set.py`, `jk_cal.py` ZAPISUJĄ ustawienia urządzeń - przeczytaj je przed uruchomieniem.
