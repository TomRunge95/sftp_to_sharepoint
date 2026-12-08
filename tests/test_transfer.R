suppressPackageStartupMessages(library(httr))
env <- new.env(parent = globalenv())
for (expr in parse("script.R")) {
  if (is.call(expr) && identical(expr[[1]], as.name("<-")) &&
      is.call(expr[[3]]) && identical(expr[[3]][[1]], as.name("function"))) eval(expr, env)
}
env$h <- NULL
env$user_id <- "test"
env$remote_base_folder <- "test"
env$access_token <- "test"
response <- function(status, body = '{"name":"file.zip"}') structure(list(
  status_code = status, headers = list(`Content-Type` = "application/json"),
  content = charToRaw(body), url = "https://example.test"
), class = "response")
fails <- function(expr) inherits(tryCatch({force(expr); NULL}, error = identity), "error")
env$curl_fetch_memory <- function(url, handle) list(content = charToRaw(switch(url,
  "sftp://test/" = "drwxr-xr-x 1 user group 0 Jan 1 00:00 a\ndrwxr-xr-x 1 user group 0 Jan 1 00:00 b\n",
  "sftp://test/a/" = "-rw-r--r-- 1 user group 10 Jan 1 00:00 data 2026.zip\n",
  "sftp://test/b/" = "-rw-r--r-- 1 user group 10 Jan 1 00:00 data 2026.zip\n"
)))
files <- env$list_sftp_zips("sftp://test/")
stopifnot(length(files) == 2, all(names(files) == "data 2026.zip"),
          endsWith(files[[1]], "data%202026.zip"))
uploads <- 0L
env$PUT <- function(...) {uploads <<- uploads + 1L; response(200L)}
stopifnot(fails(env$upload_sftp_to_onedrive_year("sftp://test/")), uploads == 0L)

env$list_sftp_zips <- function(...) setNames("sftp://test/data%202026.zip", "data 2026.zip")
env$curl_fetch_memory <- function(...) list(content = charToRaw("ZIP"))
env$GET <- function(...) response(403L)
stopifnot(fails(env$upload_sftp_to_onedrive_year("sftp://test/")), uploads == 0L)
env$GET <- function(...) response(404L)
env$PUT <- function(...) response(500L)
stopifnot(fails(env$upload_sftp_to_onedrive_year("sftp://test/")))
env$PUT <- function(url, ...) {
  stopifnot(endsWith(url, "/2026/data%202026.zip:/content"))
  uploads <<- uploads + 1L
  response(201L)
}
env$upload_sftp_to_onedrive_year("sftp://test/")
stopifnot(uploads == 1L)
env$GET <- function(...) response(200L)
env$upload_sftp_to_onedrive_year("sftp://test/")
stopifnot(uploads == 1L)
cat("Transfer checks passed\n")
