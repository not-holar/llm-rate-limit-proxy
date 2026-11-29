/// Expands to an ANSI escape sequence literal that returns the cursor to the
/// start of the current line and clears the entire line.
///
/// Used in place of a `&str` constant because [`concat!`] requires string
/// literals.
#[macro_export]
macro_rules! erase_line {
    () => {
        "\r\x1B[2K"
    };
}

/// ANSI escape sequence that returns the cursor to column 0 and clears the
/// line.
pub const ERASE_LINE: &str = erase_line!();

/// Prints formatted output to stdout and flushes immediately using a single
/// stdout lock.
///
/// Wraps [`write!`] and flushes standard output.
#[macro_export]
macro_rules! print_flush {
    ($($arg:tt)*) => {{
        use ::std::io::Write as _;
        let mut std_out = ::std::io::stdout().lock();
        let res = ::std::write!(std_out, $($arg)*);
        let _ = res.and_then(|()| std_out.flush());
    }};
}

/// Prints formatted output to stderr and flushes immediately using a single
/// stderr lock.
///
/// Wraps [`write!`] and flushes standard error.
#[macro_export]
macro_rules! eprint_flush {
    ($($arg:tt)*) => {{
        use ::std::io::Write as _;
        let mut std_err = ::std::io::stderr().lock();
        let res = ::std::write!(std_err, $($arg)*);
        let _ = res.and_then(|()| std_err.flush());
    }};
}

#[doc(hidden)]
#[macro_export]
macro_rules! erase_with {
    (@crate $sink:ident,) => {
        $crate::$sink!($crate::erase_line!())
    };
    (@crate $sink:ident, $fmt:literal $(, $($arg:tt)*)?) => {
        $crate::$sink!(
            "{}{}",
            $crate::erase_line!(),
            ::std::format_args!($fmt $(, $($arg)*)?)
        )
    };
    (@std $sink:ident,) => {
        ::std::$sink!($crate::erase_line!())
    };
    (@std $sink:ident, $fmt:literal $(, $($arg:tt)*)?) => {
        ::std::$sink!(
            "{}{}",
            $crate::erase_line!(),
            ::std::format_args!($fmt $(, $($arg)*)?)
        )
    };
}

/// Erases the current console line and writes formatted output to stdout.
///
/// Wraps [`print_flush!`].
#[macro_export]
macro_rules! erase_print {
    () => {
        $crate::erase_with!(@crate print_flush,)
    };
    ($fmt:literal $(, $($arg:tt)*)?) => {
        $crate::erase_with!(@crate print_flush, $fmt $(, $($arg)*)?)
    };
}

/// Erases the current console line and writes formatted output to stdout with
/// a trailing newline.
///
/// Wraps [`println!`].
#[macro_export]
macro_rules! erase_println {
    () => {
        $crate::erase_with!(@std println,)
    };
    ($fmt:literal $(, $($arg:tt)*)?) => {
        $crate::erase_with!(@std println, $fmt $(, $($arg)*)?)
    };
}

/// Erases the current console line and writes formatted output to stderr.
///
/// Wraps [`eprint_flush!`].
#[macro_export]
macro_rules! erase_eprint {
    () => {
        $crate::erase_with!(@crate eprint_flush,)
    };
    ($fmt:literal $(, $($arg:tt)*)?) => {
        $crate::erase_with!(@crate eprint_flush, $fmt $(, $($arg)*)?)
    };
}

/// Erases the current console line and writes formatted output to stderr with
/// a trailing newline.
///
/// Wraps [`eprintln!`].
#[macro_export]
macro_rules! erase_eprintln {
    () => {
        $crate::erase_with!(@std eprintln,)
    };
    ($fmt:literal $(, $($arg:tt)*)?) => {
        $crate::erase_with!(@std eprintln, $fmt $(, $($arg)*)?)
    };
}
