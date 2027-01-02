# PowerWall 0.1.13

Dashboard off-grid: LiFePO4 4S, BMS JK (BLE), inwerter SINUS PRO ULTRA (Modbus RTU), Tuya.

## Zawartość
- `app/` - serwer i interfejs
- `pi/` - czytniki inwertera i BMS (Raspberry Pi) z usługami systemd
- `config.example.json`, `tuya.env.example` - przykładowa konfiguracja
- `extras/powerwall_stale_alert.py` - alert po 10 min braku danych (uruchamiaj co 2 min; ustaw `URL` i `STATE`)

## Zmiany w 0.1.13
- brak pomiaru to "brak danych", nie 0; baner ze źródłem i godziną
- wykres mocy PV, domu i sieci
- kody ładowarki PV, przekaźniki i wyjście falownika
- drugi kanał gniazdka +PWR (`channels.pwr2`), przełączany razem z pierwszym
- pojemność liczona z BMS
- czytnik inwertera używa `/dev/serial/by-id/` (sprawdź nazwę swojego konwertera)

## Konfiguracja
1. W katalogu danych uzupełnij `config.json` i `tuya.env` według przykładów.
2. W `pi/` zamień `UMBREL_IP` i adres BMS `AA:BB:CC:DD:EE:FF`.
3. W `app/index.html` ustaw `SUN_LAT`, `SUN_LON`.

Skrypty `inv_set.py`, `jk_set.py`, `jk_cal.py` ZAPISUJĄ ustawienia urządzeń - przeczytaj je przed uruchomieniem.
