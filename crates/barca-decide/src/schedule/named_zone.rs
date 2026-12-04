//! An IANA time zone for chrono, read from the database bundled in the binary.
//!
//! chrono-tz compiles the database to one table entry per transition of every zone, each
//! holding a pointer the dynamic loader relocates when any `barca` process starts: 32,000
//! entries, a megabyte of private memory and 770 KiB of relocation records read at startup,
//! for a command that never names a zone (#1231). jiff's bundled database is the compiled
//! zone files as one byte string, read only when a zone is asked for, so this module puts a
//! chrono [`TimeZone`] over it. chrono-tz stays as a test dependency: the tests below hold
//! every zone to its answers.

use chrono::{Datelike, Timelike};
use chrono::{FixedOffset, LocalResult, NaiveDate, NaiveDateTime, NaiveTime, TimeZone};
use jiff::tz::{AmbiguousOffset, TimeZoneDatabase};

/// A zone of the IANA database by name (`America/New_York`), with its daylight-saving rules.
#[derive(Clone)]
pub struct NamedZone(jiff::tz::TimeZone);

impl NamedZone {
    /// The zone spelled exactly `name` in the bundled database, or `None`: names are
    /// case-sensitive, and the machine's own zone files are never read.
    pub fn named(name: &str) -> Option<Self> {
        let zone = TimeZoneDatabase::bundled().get(name).ok()?;
        // The database finds names in any letter case; `--timezone` documents the exact one.
        (zone.iana_name() == Some(name)).then_some(Self(zone))
    }

    /// The zone's name in the database.
    pub fn name(&self) -> &str {
        self.0.iana_name().unwrap_or("")
    }

    fn offset(&self, offset: jiff::tz::Offset) -> NamedOffset {
        NamedOffset {
            zone: self.clone(),
            // A zone's offset is within a day of UTC, which is what `FixedOffset` holds.
            fixed: FixedOffset::east_opt(offset.seconds())
                .unwrap_or_else(|| FixedOffset::east_opt(0).expect("zero is an offset")),
        }
    }
}

impl std::fmt::Debug for NamedZone {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

/// The offset from UTC a [`NamedZone`] has at one instant, and the zone it belongs to (chrono
/// asks an offset for its zone to move a datetime to another instant).
#[derive(Clone)]
pub struct NamedOffset {
    zone: NamedZone,
    fixed: FixedOffset,
}

impl chrono::Offset for NamedOffset {
    fn fix(&self) -> FixedOffset {
        self.fixed
    }
}

impl std::fmt::Debug for NamedOffset {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.fixed, f)
    }
}

impl std::fmt::Display for NamedOffset {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.fixed, f)
    }
}

/// `local` as the database's own datetime; `None` outside the years it covers (-9999..=9999).
fn civil(local: &NaiveDateTime) -> Option<jiff::civil::DateTime> {
    jiff::civil::DateTime::new(
        i16::try_from(local.year()).ok()?,
        i8::try_from(local.month()).ok()?,
        i8::try_from(local.day()).ok()?,
        i8::try_from(local.hour()).ok()?,
        i8::try_from(local.minute()).ok()?,
        // chrono writes a leap second as second 59 with a nanosecond of a billion or more;
        // the offset of that second is the offset of 59.
        i8::try_from(local.second()).ok()?,
        0,
    )
    .ok()
}

impl TimeZone for NamedZone {
    type Offset = NamedOffset;

    fn from_offset(offset: &NamedOffset) -> Self {
        offset.zone.clone()
    }

    fn offset_from_local_date(&self, local: &NaiveDate) -> LocalResult<NamedOffset> {
        self.offset_from_local_datetime(&local.and_time(NaiveTime::MIN))
    }

    /// A wall-clock time a daylight-saving change skips has no offset; one it repeats has
    /// two, the earlier instant's first.
    fn offset_from_local_datetime(&self, local: &NaiveDateTime) -> LocalResult<NamedOffset> {
        let Some(local) = civil(local) else {
            return LocalResult::None;
        };
        match self.0.to_ambiguous_timestamp(local).offset() {
            AmbiguousOffset::Unambiguous { offset } => LocalResult::Single(self.offset(offset)),
            AmbiguousOffset::Gap { .. } => LocalResult::None,
            AmbiguousOffset::Fold { before, after } => {
                LocalResult::Ambiguous(self.offset(before), self.offset(after))
            }
        }
    }

    fn offset_from_utc_date(&self, utc: &NaiveDate) -> NamedOffset {
        self.offset_from_utc_datetime(&utc.and_time(NaiveTime::MIN))
    }

    fn offset_from_utc_datetime(&self, utc: &NaiveDateTime) -> NamedOffset {
        let seconds = utc.and_utc().timestamp();
        // Outside the database's years, the offset of its first or last instant.
        let instant = jiff::Timestamp::from_second(seconds).unwrap_or(if seconds < 0 {
            jiff::Timestamp::MIN
        } else {
            jiff::Timestamp::MAX
        });
        self.offset(self.0.to_offset(instant))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{DateTime, Duration, Offset, Utc};

    fn fixed(result: LocalResult<impl Offset>) -> LocalResult<FixedOffset> {
        match result {
            LocalResult::None => LocalResult::None,
            LocalResult::Single(a) => LocalResult::Single(a.fix()),
            LocalResult::Ambiguous(a, b) => LocalResult::Ambiguous(a.fix(), b.fix()),
        }
    }

    #[test]
    fn names_are_exact_and_only_from_the_database() {
        assert_eq!(
            NamedZone::named("America/New_York").unwrap().name(),
            "America/New_York"
        );
        assert_eq!(
            format!("{:?}", NamedZone::named("Etc/UTC").unwrap()),
            "Etc/UTC"
        );
        for name in [
            "america/new_york",
            "AMERICA/NEW_YORK",
            "Mars/Olympus",
            "",
            "EST5EDT4",
            "+02:00",
        ] {
            assert!(NamedZone::named(name).is_none(), "{name:?}");
        }
    }

    /// Every name chrono-tz accepted is still a zone, with the same spelling.
    #[test]
    fn every_chrono_tz_zone_is_bundled() {
        let missing: Vec<&str> = chrono_tz::TZ_VARIANTS
            .iter()
            .map(|tz| tz.name())
            .filter(|name| NamedZone::named(name).is_none())
            .collect();
        assert!(
            missing.is_empty(),
            "not in the bundled database: {missing:?}"
        );
        assert!(chrono_tz::TZ_VARIANTS.len() > 500);
    }

    /// The zones the comparison below finds revised between chrono-tz's database (2025b) and
    /// the bundled one (2026f): British Columbia, Alberta and Manitoba keeping one offset all
    /// year from November 2026, Morocco's and Cuba's 2026 changes, the hour of Moldova's
    /// changes, and a correction to Baja California's 1970s. A zone joins or leaves this list
    /// only when one of the two crates is updated: read the database's NEWS for it.
    const REVISED: [&str; 19] = [
        "Africa/Casablanca",
        "Africa/El_Aaiun",
        "America/Edmonton",
        "America/Ensenada",
        "America/Havana",
        "America/Inuvik",
        "America/Rainy_River",
        "America/Santa_Isabel",
        "America/Tijuana",
        "America/Vancouver",
        "America/Winnipeg",
        "America/Yellowknife",
        "Canada/Central",
        "Canada/Mountain",
        "Canada/Pacific",
        "Cuba",
        "Europe/Chisinau",
        "Europe/Tiraspol",
        "Mexico/BajaNorte",
    ];

    /// The offsets are chrono-tz's in every zone the database has not revised since: from
    /// UTC every 61 hours over 1970-2037, and from local time every hour of 2025 and 2026,
    /// with the hours a daylight-saving change skips or repeats among them.
    #[test]
    fn offsets_match_chrono_tz_except_where_the_database_was_revised() {
        let utc = |text: &str| DateTime::parse_from_rfc3339(text).unwrap().to_utc();
        let (start, end) = (utc("1970-01-01T00:00:00Z"), utc("2037-12-31T00:00:00Z"));
        let (near, near_end) = (utc("2025-01-01T00:30:00Z"), utc("2027-01-01T00:00:00Z"));
        let mut differ = Vec::new();
        let (mut skipped, mut repeated) = (0u32, 0u32);
        for reference in chrono_tz::TZ_VARIANTS.iter() {
            let zone = NamedZone::named(reference.name()).unwrap();
            let mut same = true;
            let mut at: DateTime<Utc> = start;
            while at < end {
                let naive = at.naive_utc();
                same &= zone.offset_from_utc_datetime(&naive).fix()
                    == reference.offset_from_utc_datetime(&naive).fix();
                at += Duration::hours(61);
            }
            let mut at = near;
            while at < near_end {
                let naive = at.naive_utc();
                let ours = fixed(zone.offset_from_local_datetime(&naive));
                same &= ours == fixed(reference.offset_from_local_datetime(&naive));
                match ours {
                    LocalResult::None => skipped += 1,
                    LocalResult::Ambiguous(..) => repeated += 1,
                    LocalResult::Single(_) => {}
                }
                at += Duration::hours(1);
            }
            if !same {
                differ.push(reference.name());
            }
        }
        assert_eq!(
            differ,
            REVISED,
            "chrono-tz has {}",
            chrono_tz::IANA_TZDB_VERSION
        );
        assert!(
            skipped > 300 && repeated > 300,
            "{skipped} skipped, {repeated} repeated"
        );
    }

    /// What the revision is, for one of them: British Columbia stopped changing its clocks
    /// after March 2026, so a schedule there is at UTC-7 in December.
    #[test]
    fn a_revised_zone_has_the_newer_rules() {
        let zone = NamedZone::named("America/Vancouver").unwrap();
        let december = zone.with_ymd_and_hms(2026, 12, 3, 9, 0, 0).unwrap();
        assert_eq!(december.to_rfc3339(), "2026-12-03T09:00:00-07:00");
        let before = zone.with_ymd_and_hms(2025, 12, 3, 9, 0, 0).unwrap();
        assert_eq!(before.to_rfc3339(), "2025-12-03T09:00:00-08:00");
    }

    #[test]
    fn a_datetime_keeps_its_zone_across_a_daylight_saving_change() {
        let zone = NamedZone::named("America/New_York").unwrap();
        let before = zone.with_ymd_and_hms(2026, 3, 7, 12, 0, 0).unwrap();
        assert_eq!(before.offset().fix().local_minus_utc(), -5 * 3600);
        let after = before + Duration::days(1);
        assert_eq!(after.offset().fix().local_minus_utc(), -4 * 3600);
        assert_eq!(after.to_rfc3339(), "2026-03-08T13:00:00-04:00");
        // 02:30 on the 8th does not exist; 01:30 on November 1st happens twice.
        assert_eq!(
            zone.with_ymd_and_hms(2026, 3, 8, 2, 30, 0),
            LocalResult::None
        );
        let twice = zone.with_ymd_and_hms(2026, 11, 1, 1, 30, 0);
        assert_eq!(
            fixed(twice.map(|t| t.offset().clone())),
            LocalResult::Ambiguous(
                FixedOffset::west_opt(4 * 3600).unwrap(),
                FixedOffset::west_opt(5 * 3600).unwrap()
            )
        );
    }

    #[test]
    fn years_outside_the_database_do_not_panic() {
        let zone = NamedZone::named("Europe/Paris").unwrap();
        let far = NaiveDate::from_ymd_opt(200_000, 1, 1)
            .unwrap()
            .and_time(NaiveTime::MIN);
        assert_eq!(
            fixed(zone.offset_from_local_datetime(&far)),
            LocalResult::None
        );
        assert_eq!(
            zone.offset_from_utc_datetime(&far).fix().local_minus_utc(),
            3600
        );
        let early = NaiveDate::from_ymd_opt(-200_000, 1, 1)
            .unwrap()
            .and_time(NaiveTime::MIN);
        assert_eq!(
            zone.offset_from_utc_datetime(&early)
                .fix()
                .local_minus_utc(),
            561
        );
    }
}
