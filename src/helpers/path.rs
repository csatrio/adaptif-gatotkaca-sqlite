//! What the path of a database says, as SQLite reads it: a file name or a `file:` URI.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::constants;
use std::borrow::Cow;

// ============================================================================
// Path Definition
// ============================================================================

/// The size of the database file `path` names, 0 if it does not exist yet, or `None` for a database with no file (in
/// memory). `Err`: the file system would not say.
pub(crate) fn database_file_len(path: &str) -> std::io::Result<Option<u64>> {
    let Some(file) = database_file(path) else {
        return Ok(None);
    };
    // The WAL holds pages not yet checkpointed into the file: a database is as large as both.
    let len_of = |file: &str| match std::fs::metadata(file) {
        Ok(meta) => Ok(meta.len()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(e) => Err(e),
    };
    let wal = [file.as_str(), constants::WAL_FILE_SUFFIX].concat();
    Ok(Some(len_of(&file)?.saturating_add(len_of(&wal)?)))
}

/// The file `path` names, or `None` for a database with no file. A `file:` URI is read as SQLite reads it: the path before
/// `?`, with `//` after the scheme taken as an empty authority.
fn database_file(path: &str) -> Option<String> {
    match path.strip_prefix(constants::URI_FILE_PREFIX) {
        Some(uri) => {
            let (name, query) = split_uri(uri);
            if is_memory_name(name)
                || has_uri_param(query, constants::MODE, constants::MEMORY_LOWER, true)
                || has_uri_param(query, constants::VFS, constants::MEMDB, false)
            {
                return None;
            }
            percent_decode(uri_file(name)?)
        }
        None if path == constants::MEMORY_PATH || path.is_empty() => None,
        None => Some(path.to_owned()),
    }
}

/// The file a URI's name stands for, without its authority: `file://localhost/x` and `file:///x` name `/x`. `None` for
/// any other authority, which SQLite refuses, and so does `open`.
fn uri_file(name: &str) -> Option<&str> {
    let Some(rest) = name.strip_prefix(constants::URI_AUTHORITY_START) else {
        return Some(name);
    };
    let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    (authority.is_empty() || authority == constants::LOCALHOST).then_some(path)
}

/// A URI's name and its query, without the fragment.
fn split_uri(uri: &str) -> (&str, &str) {
    let uri = uri.split_once('#').map_or(uri, |(before, _)| before);
    uri.split_once('?').unwrap_or((uri, ""))
}

/// Whether a URI's query sets `key` to `value`, read as SQLite reads it: `%XX` escapes decoded in both, and of a key
/// given twice the last one counts (`mode`, `cache`) or the first (`vfs`), as `last` says.
fn has_uri_param(query: &str, key: &str, value: &str, last: bool) -> bool {
    let mut values = query.split('&').filter_map(|param| {
        let (name, given) = param.split_once('=').unwrap_or((param, ""));
        (percent_decode(name).as_deref() == Some(key)).then(|| percent_decode(given))
    });
    let found = if last {
        values.next_back()
    } else {
        values.next()
    };
    found.flatten().as_deref() == Some(value)
}

/// Whether a URI's name is `:memory:`, escapes decoded.
fn is_memory_name(name: &str) -> bool {
    percent_decode(name).as_deref() == Some(constants::MEMORY_PATH)
}

/// A URI's name with its `%XX` escapes decoded, as SQLite decodes them. `None` when it is not UTF-8 once decoded.
fn percent_decode(name: &str) -> Option<String> {
    let bytes = name.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    let hex = |at: usize| bytes.get(at).and_then(|b| char::from(*b).to_digit(16));
    while let Some(&byte) = bytes.get(i) {
        match (byte, hex(i + 1), hex(i + 2)) {
            // BRANCH: `%00` ends the text, as it does for SQLite
            (b'%', Some(0), Some(0)) => break,
            (b'%', Some(high), Some(low)) => {
                // Two hex digits make one byte: below 256.
                out.push(u8::try_from(high * 16 + low).ok()?);
                i += 3;
            }
            _ => {
                out.push(byte);
                i += 1;
            }
        }
    }
    String::from_utf8(out).ok()
}

/// Whether SQLite opens `path` as a database private to each connection: the empty path, a URI that names no file
/// (`file:`, a temporary database), an in-memory URI without a shared cache, or a `memdb` name that does not start with
/// `/` (only those are shared between connections).
pub(crate) fn gives_each_connection_its_own(path: &str) -> bool {
    let Some(uri) = path.strip_prefix(constants::URI_FILE_PREFIX) else {
        return path.is_empty();
    };
    let (name, query) = split_uri(uri);
    // BRANCH: the memdb VFS shares a database only under a name that starts with `/`
    if has_uri_param(query, constants::VFS, constants::MEMDB, false) {
        return !percent_decode(name).is_some_and(|name| name.starts_with('/'));
    }
    // BRANCH: in memory: one database only through a shared cache
    if is_memory_name(name) || has_uri_param(query, constants::MODE, constants::MEMORY_LOWER, true)
    {
        return !has_uri_param(query, constants::CACHE, constants::SHARED, true);
    }
    // No file named: SQLite gives each connection a temporary database.
    uri_file(name).is_some_and(str::is_empty)
}

/// `path` with a relative file name made absolute, against the directory the process is in now. Every reader opens the
/// path when its thread first reads, which may be after the process has moved to another directory: it would open
/// another file of that name there, or none. A path that cannot be resolved (no current directory, a name that is not
/// UTF-8 once joined) is kept as given, and so is a URI for a VFS of its own, whose names are its own business.
pub(crate) fn resolved_once(path: &str) -> Box<str> {
    let Some(uri) = path.strip_prefix(constants::URI_FILE_PREFIX) else {
        return std::path::absolute(path)
            .ok()
            .and_then(|absolute| absolute.to_str().map(Box::from))
            .unwrap_or_else(|| path.into());
    };
    let (name, query) = split_uri(uri);
    // The VFS named, if one is: the first `vfs`, as SQLite takes it. Those of SQLite's own that name files as the
    // default one does are resolved too.
    let vfs = query.split('&').find_map(|param| {
        let (key, value) = param.split_once('=').unwrap_or((param, ""));
        (percent_decode(key).as_deref() == Some(constants::VFS)).then(|| percent_decode(value))
    });
    let names_files = match &vfs {
        None => true,
        Some(Some(vfs)) => {
            matches!(
                vfs.as_str(),
                constants::UNIX
                    | constants::UNIX_EXCL
                    | constants::UNIX_NONE
                    | constants::UNIX_DOTFILE
            )
        }
        Some(None) => false,
    };
    let in_memory = is_memory_name(name)
        || has_uri_param(query, constants::MODE, constants::MEMORY_LOWER, true);
    // BRANCH: absolute already (an authority is followed by one; a leading `/` may be written `%2F`), in memory, or
    // not ours to read
    if !names_files || in_memory || percent_decode(name).is_none_or(|name| name.starts_with('/')) {
        return path.into();
    }
    let Some(directory) = std::env::current_dir()
        .ok()
        .and_then(|directory| directory.to_str().map(str::to_owned))
    else {
        return path.into();
    };
    // What a URI reads as its own is escaped: `%`, and the `?` and `#` that would end the name.
    let mut resolved = String::with_capacity(path.len() + directory.len() + 8);
    resolved.push_str(constants::URI_FILE_PREFIX);
    for c in directory.chars() {
        match c {
            '%' => resolved.push_str(constants::ESCAPED_PERCENT),
            '?' => resolved.push_str(constants::ESCAPED_QUESTION_MARK),
            '#' => resolved.push_str(constants::ESCAPED_HASH),
            c => resolved.push(c),
        }
    }
    if !resolved.ends_with('/') {
        resolved.push('/');
    }
    resolved.push_str(uri);
    resolved.into()
}

/// `path` for a connection that only reads. A URI's `mode=rw` or `mode=rwc` asks for more than a read-only connection
/// may have, and SQLite refuses to open it (`access mode not allowed`): the reader asks for `mode=ro`.
pub(crate) fn read_only_uri(path: &str) -> Cow<'_, str> {
    let Some((before, rest)) = path
        .strip_prefix(constants::URI_FILE_PREFIX)
        .and_then(|_| path.split_once('?'))
    else {
        return Cow::Borrowed(path);
    };
    let (query, fragment) = match rest.split_once('#') {
        Some((query, fragment)) => (query, Some(fragment)),
        None => (rest, None),
    };
    let writes = |param: &str| {
        let (key, value) = param.split_once('=').unwrap_or((param, ""));
        percent_decode(key).as_deref() == Some(constants::MODE)
            && matches!(
                percent_decode(value).as_deref(),
                Some(constants::RW | constants::RWC)
            )
    };
    // BRANCH: nothing to change (the usual case: no copy)
    if !query.split('&').any(writes) {
        return Cow::Borrowed(path);
    }
    let mut uri = String::with_capacity(path.len());
    uri.push_str(before);
    for (i, param) in query.split('&').enumerate() {
        uri.push(if i == 0 { '?' } else { '&' });
        uri.push_str(if writes(param) {
            constants::URI_READ_ONLY
        } else {
            param
        });
    }
    if let Some(fragment) = fragment {
        uri.push('#');
        uri.push_str(fragment);
    }
    Cow::Owned(uri)
}
