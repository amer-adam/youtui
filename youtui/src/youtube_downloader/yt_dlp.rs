use crate::youtube_downloader::{YoutubeMusicDownload, YoutubeMusicDownloader};
use bytes::Bytes;
use futures::{Stream, TryStreamExt};
use std::ffi::OsString;
use std::ops::Deref;
use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;
use tempfile::{NamedTempFile, TempDir, TempPath};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Child;

#[derive(Clone)]
/// # Note
/// Cheap to clone due to use of Arc to store internals.
pub struct YtDlpDownloader {
    yt_dlp_command: Arc<OsString>,
    /// Contents of the cookie file to pass to yt-dlp, if any.
    netscape_cookies: Option<Arc<str>>,
}

/// Temporary cookie file, that is deleted on drop.
///
/// yt-dlp rewrites its cookie file on exit, so each download gets its own file.
/// The file is in its own directory so that if yt-dlp outlives this struct it
/// can't recreate the file.
struct CookieFile {
    // Fields are dropped in order - file must be deleted before directory.
    path: TempPath,
    _dir: TempDir,
}

impl CookieFile {
    fn new(netscape_cookies: &str) -> std::io::Result<Self> {
        let dir = TempDir::with_prefix("youtui-")?;
        // On unix, NamedTempFile is only accessible by the current user.
        let path = NamedTempFile::new_in(dir.path())?.into_temp_path();
        std::fs::write(&path, netscape_cookies)?;
        Ok(Self { path, _dir: dir })
    }
    fn path(&self) -> &Path {
        &self.path
    }
}

/// Convert the value of a `Cookie` header to the Netscape cookie file format
/// used by yt-dlp.
fn cookie_header_to_netscape(cookies: &str) -> String {
    let mut output = String::from("# Netscape HTTP Cookie File\n");
    for (name, value) in cookies
        .split(';')
        .map(str::trim)
        // Control characters would corrupt the file, and aren't valid in cookies.
        .filter(|cookie| !cookie.contains(char::is_control))
        .filter_map(|cookie| cookie.split_once('='))
    {
        // Fields: domain, include subdomains, path, https only, expiry (0 for
        // session cookie), name, value.
        output.push_str(&format!(
            ".youtube.com\tTRUE\t/\tTRUE\t0\t{name}\t{value}\n"
        ));
    }
    output
}

#[derive(Debug)]
pub enum YtDlpDownloaderError {
    IoError { message: String },
    NoOutput,
    InvalidFilesizeOutput { output: String },
}

impl std::fmt::Display for YtDlpDownloaderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            YtDlpDownloaderError::IoError { message } => {
                write!(f, "Error running yt-dlp - <{message}>")
            }
            YtDlpDownloaderError::NoOutput => {
                write!(
                    f,
                    "Error running yt-dlp - no output when output was expected"
                )
            }
            YtDlpDownloaderError::InvalidFilesizeOutput { output } => write!(
                f,
                "Error running yt-dlp - received <{output}> instead of filesize on stderr"
            ),
        }
    }
}

impl YtDlpDownloader {
    /// `cookies` is the value of the `Cookie` header from a logged in browser.
    pub fn new(yt_dlp_command: String, cookies: Option<&str>) -> Self {
        Self {
            yt_dlp_command: Arc::new(yt_dlp_command.into()),
            netscape_cookies: cookies.map(|cookies| cookie_header_to_netscape(cookies).into()),
        }
    }
    pub async fn get_version(self) -> Result<String, YtDlpDownloaderError> {
        let output = tokio::process::Command::new(self.yt_dlp_command.deref())
            .arg("--version")
            .output()
            .await
            .map_err(|e| YtDlpDownloaderError::IoError {
                message: format!("{e}"),
            })?;
        String::from_utf8(output.stdout).map_err(|e| YtDlpDownloaderError::InvalidFilesizeOutput {
            output: e.to_string(),
        })
    }
}

impl YoutubeMusicDownloader for YtDlpDownloader {
    type Error = YtDlpDownloaderError;

    async fn stream_song(
        &self,
        song_video_id: impl AsRef<str> + Send,
    ) -> Result<
        YoutubeMusicDownload<impl Stream<Item = Result<Bytes, Self::Error>> + Send>,
        Self::Error,
    > {
        let command = self.yt_dlp_command.clone();
        let netscape_cookies = self.netscape_cookies.clone();
        async move {
            let args = vec![
                // Force yt-dlp to stick to youtube downloading - sometimes its
                // inferred if the ID doesn't start with a number but this is
                // safer.
                "--default-search",
                "ytsearch",
                // First, print filesize in bytes to stderr
                "--print",
                "filesize",
                // Force download the song even though print mode is used
                "--no-simulate",
                "-q",
                "--no-warnings",
                // Best Audio, m4a (otherwise downloads unsupported webm format)
                "-f",
                "ba[ext=m4a]",
                // Output song bytes to stdout
                "-o",
                "-",
                // If the id starts with a hyphen yt-dlp will think that this
                // its a command line argument instead of an ID; "--" escapes
                // it.
                "--",
                song_video_id.as_ref(),
            ];
            let cookie_file = netscape_cookies
                .as_deref()
                .map(CookieFile::new)
                .transpose()
                .map_err(|e| YtDlpDownloaderError::IoError {
                    message: format!("unable to create cookie file: {e}"),
                })?;
            let mut command = tokio::process::Command::new(command.deref());
            if let Some(cookie_file) = &cookie_file {
                command.arg("--cookies").arg(cookie_file.path());
            }
            let proc = command
                .args(args)
                .stderr(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()
                .map_err(|e| YtDlpDownloaderError::IoError {
                    message: format!("{e}"),
                })?;
            // Consider no stdout and/or no stdout to be an error.
            // In future, could consider reading stderr if no stdout as it may
            // contain an error message.
            let Child {
                stderr: Some(stderr),
                stdout: Some(stdout),
                ..
            } = proc
            else {
                return Err(YtDlpDownloaderError::NoOutput);
            };
            let stderr = BufReader::new(stderr)
                .lines()
                .next_line()
                .await
                .ok()
                .flatten()
                .ok_or(YtDlpDownloaderError::NoOutput)?;
            let total_size_bytes = str::parse(&stderr)
                .map_err(|_| YtDlpDownloaderError::InvalidFilesizeOutput { output: stderr })?;
            let stream = tokio_util::io::ReaderStream::new(stdout).map_err(move |e| {
                // Cookie file needs to exist until yt-dlp has finished.
                let _ = &cookie_file;
                YtDlpDownloaderError::IoError {
                    message: format!("{e}"),
                }
            });
            Ok(YoutubeMusicDownload {
                total_size_bytes,
                song: stream,
            })
        }
        .await
    }
}

#[cfg(test)]
mod tests {
    use crate::youtube_downloader::yt_dlp::{
        CookieFile, YtDlpDownloader, cookie_header_to_netscape,
    };
    use crate::youtube_downloader::{YoutubeMusicDownload, YoutubeMusicDownloader};
    use bytes::Bytes;
    use futures::StreamExt;
    use pretty_assertions::assert_eq;

    #[test]
    fn test_cookie_header_to_netscape() {
        assert_eq!(
            cookie_header_to_netscape("SID=abc.123; PREF=f6=80&tz=UTC;__Secure-3PSID=x\n"),
            "# Netscape HTTP Cookie File\n\
             .youtube.com\tTRUE\t/\tTRUE\t0\tSID\tabc.123\n\
             .youtube.com\tTRUE\t/\tTRUE\t0\tPREF\tf6=80&tz=UTC\n\
             .youtube.com\tTRUE\t/\tTRUE\t0\t__Secure-3PSID\tx\n"
        );
    }
    #[test]
    fn test_cookie_header_to_netscape_skips_invalid_cookies() {
        assert_eq!(
            cookie_header_to_netscape("novalue; A=1\t2; B=3;"),
            "# Netscape HTTP Cookie File\n.youtube.com\tTRUE\t/\tTRUE\t0\tB\t3\n"
        );
    }
    #[test]
    fn test_cookie_file_is_deleted_on_drop() {
        let cookie_file = CookieFile::new("cookies").unwrap();
        let path = cookie_file.path().to_path_buf();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "cookies");
        drop(cookie_file);
        assert!(!path.exists());
        assert!(!path.parent().unwrap().exists());
    }

    #[tokio::test]
    #[ignore = "Network and yt-dlp required"]
    async fn test_downloading_a_song_with_ytdlp() {
        let downloader = YtDlpDownloader::new("yt-dlp".to_string(), None);
        let YoutubeMusicDownload { song: stream, .. } =
            downloader.stream_song("lYBUbBu4W08").await.unwrap();
        stream
            .map(|item| item.unwrap())
            .collect::<Vec<Bytes>>()
            .await;
    }
}
