
library(httr)
library(AzureAuth)
library(jsonlite)
library(curl)

tenant <- Sys.getenv("TENANT_ID")
app_id <- Sys.getenv("APP_ID")
secret <- Sys.getenv("SECRET_ID")

tok <- get_azure_token(
  resource = "https://graph.microsoft.com/",
  tenant = tenant,
  app = app_id,
  password = secret,
  auth_type = "authorization_code"
)


remote_base_folder <- Sys.getenv("BASE_FOLDER")


access_token <- tok$credentials$access_token

# -------------------------------
# Konfiguration
# -------------------------------
user_id            <- Sys.getenv("EMAIL")
sftp_url           <- Sys.getenv("SFTP_URL")     

h <- new_handle(userpwd = Sys.getenv("DATA_PW"))

# -------------------------------
# Datei-Existenz NUR per Dateiname prüfen
# -------------------------------
file_exists_onedrive <- function(file_name, year_folder) {
  url <- paste0(
    "https://graph.microsoft.com/v1.0/users/", user_id,
    "/drive/root:/", remote_base_folder, "/", year_folder, "/", URLencode(file_name, reserved = TRUE)
  )
  
  res <- GET(
    url,
    add_headers(Authorization = paste("Bearer", access_token))
  )
  
  if (status_code(res) == 404) return(FALSE)
  stop_for_status(res)
  status_code(res) == 200
}

# -------------------------------
# SFTP → OneDrive (rekursiv, nach Jahr)
# -------------------------------
list_sftp_zips <- function(remote_dir) {
  listing <- strsplit(rawToChar(curl_fetch_memory(remote_dir, handle = h)$content), "\r?\n")[[1]]
  files <- character()
  
  for (line in listing) {
    line <- trimws(line)
    if (!nzchar(line)) next
    if (!grepl("^[d-]", line)) {
      if (startsWith(line, "l")) next
      stop("Nicht unterstütztes SFTP-Verzeichnisformat.")
    }
    name <- sub("^(\\S+\\s+){8}", "", line, perl = TRUE)
    if (identical(name, line)) stop("Ungültiger SFTP-Verzeichniseintrag.")
    
    if (name %in% c(".", "..")) next
    
    is_dir     <- grepl("^d", line)
    remote_path <- paste0(remote_dir, URLencode(name, reserved = TRUE), ifelse(is_dir, "/", ""))
    
    if (is_dir) {
      files <- c(files, list_sftp_zips(remote_path))
      
    } else if (grepl("\\.zip$", name, ignore.case = TRUE)) {
      
      files <- c(files, setNames(remote_path, name))
    }
  }
  files
}

upload_sftp_to_onedrive_year <- function(remote_dir) {
  files <- list_sftp_zips(remote_dir)
  years <- sub(".*(\\d{4})\\.zip$", "\\1", names(files), ignore.case = TRUE)
  years[!grepl("^\\d{4}$", years)] <- "UNKNOWN"
  targets <- paste(years, names(files), sep = "/")
  if (anyDuplicated(targets)) {
    stop("Mehrere Quelldateien haben dasselbe Ziel: ", targets[duplicated(targets)][1])
  }

  for (i in seq_along(files)) {
      name <- names(files)[i]
      year <- years[i]
      remote_path <- files[[i]]
      
      # Existenzprüfung
      if (file_exists_onedrive(name, year)) {
        cat("Überspringe (bereits vorhanden):", name, "\n")
        next
      }
      
      cat("Hochladen:", remote_path, "→", year, "/", name, "\n")
      
      # Datei vom SFTP in RAM laden
      tf <- curl_fetch_memory(remote_path, handle = h)
      
      # Upload-URL (mit user_id!)
      upload_url <- paste0(
        "https://graph.microsoft.com/v1.0/users/", user_id,
        "/drive/root:/", remote_base_folder, "/", year, "/", URLencode(name, reserved = TRUE), ":/content"
      )
      
      res <- PUT(
        url = upload_url,
        add_headers(Authorization = paste("Bearer", access_token)),
        body = tf$content
      )
      
      stop_for_status(res)
      upload_result <- content(res, as = "parsed")
      
      if (!is.null(upload_result$error)) {
        stop("Upload fehlgeschlagen: ", upload_result$error$message)
      } else {
        cat("✅ Erfolgreich:", upload_result$name, "\n")
      }
  }
}

# -------------------------------
# Start
# -------------------------------
upload_sftp_to_onedrive_year(sftp_url)

