//! Reloj del núcleo: todas las marcas temporales se guardan en milisegundos Unix.

use std::time::{SystemTime, UNIX_EPOCH};

/// Marca temporal actual en milisegundos desde la época Unix.
/// Si el reloj del sistema estuviera antes de 1970 devuelve 0 en lugar de fallar.
pub fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as i64)
        .unwrap_or(0)
}

/// Convierte una marca de milisegundos a una fecha ISO-8601 UTC (`2026-12-09T12:34:56.789Z`).
///
/// Se calcula con aritmética de calendario propia para no añadir una dependencia de fechas.
pub fn to_iso8601(millis: i64) -> String {
    let millis = millis.max(0);
    let seconds = millis / 1000;
    let fraction = millis % 1000;
    let days = seconds.div_euclid(86_400);
    let seconds_of_day = seconds.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    let hour = seconds_of_day / 3600;
    let minute = (seconds_of_day % 3600) / 60;
    let second = seconds_of_day % 60;
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{fraction:03}Z")
}

/// Algoritmo de conversión días-desde-la-época a calendario gregoriano (Howard Hinnant).
fn civil_from_days(days_since_epoch: i64) -> (i64, u32, u32) {
    let z = days_since_epoch + 719_468;
    let era = z.div_euclid(146_097);
    let day_of_era = z.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let mp = (5 * day_of_year + 2) / 153;
    let day = (day_of_year - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if month <= 2 { year + 1 } else { year }, month, day)
}

#[cfg(test)]
mod tests {
    use super::{civil_from_days, now_millis, to_iso8601};

    #[test]
    fn formats_known_instants() {
        assert_eq!(to_iso8601(0), "1970-01-01T00:00:00.000Z");
        // 2000-02-29T12:00:00Z (año bisiesto).
        assert_eq!(to_iso8601(951_825_600_000), "2000-02-29T12:00:00.000Z");
        // 2026-12-09T00:00:00Z.
        assert_eq!(to_iso8601(1_796_774_400_000), "2026-12-09T00:00:00.000Z");
        assert_eq!(to_iso8601(-5), "1970-01-01T00:00:00.000Z");
    }

    #[test]
    fn calendar_matches_reference_dates() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(10_957), (2000, 1, 1));
        assert_eq!(civil_from_days(11_016), (2000, 2, 29));
    }

    #[test]
    fn clock_is_monotonic_enough() {
        let first = now_millis();
        std::thread::sleep(std::time::Duration::from_millis(5));
        let second = now_millis();
        assert!(second >= first);
        assert!(first > 1_700_000_000_000, "reloj fuera de rango: {first}");
    }
}
