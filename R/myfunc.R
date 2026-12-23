library(rvest)
library(httr)
library(readr)
library(tibble)
library(telegram.bot)
library(xml2)
library(purrr)
library(dplyr)
library(jsonlite)

bot=Bot(token=Sys.getenv("telegram_bot_token"))
kw_bot=Bot(token=Sys.getenv("telegram_kw_token"))
chat_id <- 1278251780

tele_bot_send<-function(send_msg){
  bot$sendMessage(chat_id = chat_id, text = send_msg)
}

tele_kwbot_send<-function(send_msg){
  kw_bot$sendMessage(chat_id = chat_id, text = send_msg)
}




#cal Ema input xts output xts for kindx
cal_ema.xts <- function(ohlc.xts) {
  ohlc.xts$ema5<-EMA(ohlc.xts$close,n=5)
  ohlc.xts$ema20<-EMA(ohlc.xts$close,n=20)
  ohlc.xts$ema50<-EMA(ohlc.xts$close,n=50)
  ohlc.xts$ema5diff<-ohlc.xts$close-ohlc.xts$ema5
  ohlc.xts$ema20diff<-ohlc.xts$close-ohlc.xts$ema20
  ohlc.xts$ema50diff<-ohlc.xts$close-ohlc.xts$ema50
  
  ohlc.xts$ema5diffn<-(ohlc.xts$ema5diff/ohlc.xts$close)*100
  ohlc.xts$ema20diffn<-(ohlc.xts$ema20diff/ohlc.xts$close)*100
  ohlc.xts$ema50diffn<-(ohlc.xts$ema50diff/ohlc.xts$close)*100
  
  return(ohlc.xts)
}

#cal Ema input xts output xts for uidx
cal_ema.uxts <- function(ohlc.xts) {
  ohlc.xts$ema5<-EMA(Cl(ohlc.xts),n=5)
  ohlc.xts$ema20<-EMA(Cl(ohlc.xts),n=20)
  ohlc.xts$ema50<-EMA(Cl(ohlc.xts),n=50)
  ohlc.xts$ema5diff<-Cl(ohlc.xts)-ohlc.xts$ema5
  ohlc.xts$ema20diff<-Cl(ohlc.xts)-ohlc.xts$ema20
  ohlc.xts$ema50diff<-Cl(ohlc.xts)-ohlc.xts$ema50
  
  ohlc.xts$ema5diffn<-(ohlc.xts$ema5diff/Cl(ohlc.xts))*100
  ohlc.xts$ema20diffn<-(ohlc.xts$ema20diff/Cl(ohlc.xts))*100
  ohlc.xts$ema50diffn<-(ohlc.xts$ema50diff/Cl(ohlc.xts))*100
  
  
  return(ohlc.xts)
}



#parse KRX

`%||%` <- function(x, y) if (is.null(x) || length(x) == 0) y else x

parse_krx_response <- function(res) {
  ct  <- headers(res)[["content-type"]] %||% ""
  txt <- content(res, as = "text", encoding = "UTF-8")
  
  # JSON
  if (grepl("json", ct, ignore.case = TRUE)) {
    js <- fromJSON(txt, simplifyVector = TRUE)
    return(as_tibble(js$OutBlock_1))
  }
  
  # XML
  if (grepl("xml", ct, ignore.case = TRUE) || grepl("^\\s*<\\?xml", txt)) {
    doc <- read_xml(txt)
    nodes <- xml_find_all(doc, ".//OutBlock_1")
    
    rows <- map(nodes, function(n) {
      kids <- xml_children(n)
      as.list(setNames(xml_text(kids), xml_name(kids)))
    })
    return(bind_rows(rows))
  }
  
  stop("Unknown response format")
}

fetch_market_bydd <- function(basDd, market,
                              auth_key,
                              base_url = "https://data-dbg.krx.co.kr/svc/apis/") {
  
  api_id <- switch(
    market,
    KOSPI  = "sto/stk_bydd_trd",
    KOSDAQ = "sto/ksq_bydd_trd",
    ETF    = "etp/etf_bydd_trd",
    stop("Unknown market")
  )
  
  url <- paste0(base_url, "/", api_id)
  
  res <- GET(
    url,
    query = list(basDd = basDd),
    add_headers(AUTH_KEY = auth_key),
    user_agent("Mozilla/5.0"),
    timeout(20)
  )
  
  stop_for_status(res)
  
  df <- parse_krx_response(res)
  
  if (nrow(df) == 0) return(tibble())
  
  df %>%
    mutate(
      MARKET = market,
      BAS_DD = basDd
    )
}

#function for jm_code get
code_get <- function() {
  auth_key <- "8F3C1451B12547D3B544D148371C69E0ED63FAA6"
  start_lag <- 1
  max_lookback <- 10
  markets <- c("KOSPI", "KOSDAQ", "ETF")
  
  for (i in 0:max_lookback) {
    
    basDd <- format(Sys.Date() - (start_lag + i), "%Y%m%d")
    message("Trying basDd = ", basDd)
    
    raw_all <- dplyr::bind_rows(
      lapply(markets, function(mkt) {
        message("  Fetching ", mkt)
        fetch_market_bydd(basDd, mkt, auth_key)
      })
    )
    
    if (nrow(raw_all) > 0) {
      message("✔ Success at basDd = ", basDd)
      
      symbol_list <- raw_all %>%
        dplyr::transmute(
          market    = MARKET,
          name      = ISU_NM,
          code      = ISU_CD,
          scode     = ISU_CD,
          marketcap = readr::parse_number(MKTCAP),
          shares    = readr::parse_number(LIST_SHRS)
        ) %>%
        dplyr::distinct() %>%
        dplyr::mutate(
          yhcode = dplyr::case_when(
            market %in% c("KOSPI", "ETF") ~ paste0(scode, ".KS"),
            market == "KOSDAQ"            ~ paste0(scode, ".KQ"),
            TRUE                          ~ NA_character_
          )
        )
      
      return(symbol_list)
    }
    
    message("✘ No data at basDd = ", basDd)
  }
  
  stop("No data found within lookback window (", max_lookback, " days)")
}

tqk_get <- function(tgt_code,
                    from = "2025-01-01") {
  
  # --- 1) 전역 code DF에서 yhcode 찾기 ---
  if (!exists("code", envir = .GlobalEnv)) {
    stop("Global dataframe `code` does not exist.")
  }
  code_df <- get("code", envir = .GlobalEnv)
  
  if (!all(c("code", "yhcode") %in% names(code_df))) {
    stop("`code` must contain columns: code, yhcode")
  }
  
  tgt_code <- as.character(tgt_code)
  
  hit <- code_df[code_df$code == tgt_code, , drop = FALSE]
  if (nrow(hit) == 0) stop("No match for tgt_code = ", tgt_code)
  if (nrow(hit) > 1) stop("Multiple matches for tgt_code = ", tgt_code)
  
  yh <- hit$yhcode[[1]]
  
  # --- 2) Yahoo에서 OHLC 가져오기 (xts) ---
  xts_obj <- suppressWarnings(
    quantmod::getSymbols(
      Symbols = yh,
      src = "yahoo",
      from = from,
      auto.assign = FALSE
    )
  )
  if (!inherits(xts_obj, "xts")) stop("Failed to fetch data for ", yh)
  
  # --- 3) xts -> data.frame(x_ohlc) ---
  x_ohlc <- data.frame(
    date     = as.Date(zoo::index(xts_obj)),
    open     = as.numeric(quantmod::Op(xts_obj)),
    high     = as.numeric(quantmod::Hi(xts_obj)),
    low      = as.numeric(quantmod::Lo(xts_obj)),
    close    = as.numeric(quantmod::Cl(xts_obj)),
    volume   = as.numeric(quantmod::Vo(xts_obj)),
    adjusted = as.numeric(quantmod::Ad(xts_obj)),
    stringsAsFactors = FALSE
  )
  
# 1) LOCF (앞으로)
x_ohlc <- x_ohlc %>%
  dplyr::mutate(
    open   = zoo::na.locf(open,   na.rm = FALSE),
    high   = zoo::na.locf(high,   na.rm = FALSE),
    low    = zoo::na.locf(low,    na.rm = FALSE),
    close  = zoo::na.locf(close,  na.rm = FALSE),
    volume = zoo::na.locf(volume, na.rm = FALSE)
  )

# 2) NOCB (뒤로: 시작 구간 NA 메우기)
x_ohlc <- x_ohlc %>%
  dplyr::mutate(
    open   = zoo::na.locf(open,   fromLast = TRUE, na.rm = FALSE),
    high   = zoo::na.locf(high,   fromLast = TRUE, na.rm = FALSE),
    low    = zoo::na.locf(low,    fromLast = TRUE, na.rm = FALSE),
    close  = zoo::na.locf(close,  fromLast = TRUE, na.rm = FALSE),
    volume = zoo::na.locf(volume, fromLast = TRUE, na.rm = FALSE)
  )

  
  # --- 4) 네가 원한 "뒤처리" (chgr, pswing, nswing) ---
  # 전일 close / 전일 high / 전일 low
  pcl   <- dplyr::lag(x_ohlc$close)
  phigh <- dplyr::lag(x_ohlc$high)
  plow  <- dplyr::lag(x_ohlc$low)
  
  # chgr: 전일 close 대비 금일 close 변화율(%)
  chgr <- round((x_ohlc$close / pcl - 1) * 100, 1)
  
  # pswing/nswing: 전일 close 대비 전일 high/low 스윙(%)
  pswing <- round((phigh - pcl) / pcl * 100, 1)
  nswing <- round((plow  - pcl) / pcl * 100, 1)
  
  # NA(첫 행) -> 0 처리
  chgr[is.na(chgr)]     <- 0
  pswing[is.na(pswing)] <- 0
  nswing[is.na(nswing)] <- 0
  
  x_ohlc$chgr   <- chgr
  x_ohlc$pswing <- pswing
  x_ohlc$nswing <- nswing
  
  # --- 5) 반환 (네가 지정한 컬럼만 tibble) ---
  tibble::as_tibble(
    x_ohlc[, c("date", "open", "high", "low", "close", "volume", "chgr", "pswing", "nswing")]
  )
  print(dim(x_ohlc))
  return(x_ohlc)
}

etf_get <- function(tgt_code,
                    from='2025-01-01') {
  
  # --- 1) 전역 code DF에서 yhcode 찾기 ---
  if (!exists("code", envir = .GlobalEnv)) {
    stop("Global dataframe `code` does not exist.")
  }
  code_df <- get("code", envir = .GlobalEnv)
  
  if (!all(c("code", "yhcode") %in% names(code_df))) {
    stop("`code` must contain columns: code, yhcode")
  }
  
  tgt_code <- as.character(tgt_code)
  
  hit <- code_df[code_df$code == tgt_code, , drop = FALSE]
  if (nrow(hit) == 0) stop("No match for tgt_code = ", tgt_code)
  if (nrow(hit) > 1) stop("Multiple matches for tgt_code = ", tgt_code)
  
  yh <- hit$yhcode[[1]]
  
  # --- 2) Yahoo에서 OHLC 가져오기 (xts) ---
  xts_obj <- suppressWarnings(
    quantmod::getSymbols(
      Symbols = yh,
      src = "yahoo",
      from = from,
      auto.assign = FALSE
    )
  )
  if (!inherits(xts_obj, "xts")) stop("Failed to fetch data for ", yh)
  
  # --- 3) xts -> data.frame(x_ohlc) ---
  x_ohlc <- data.frame(
    date     = as.Date(zoo::index(xts_obj)),
    open     = as.numeric(quantmod::Op(xts_obj)),
    high     = as.numeric(quantmod::Hi(xts_obj)),
    low      = as.numeric(quantmod::Lo(xts_obj)),
    close    = as.numeric(quantmod::Cl(xts_obj)),
    volume   = as.numeric(quantmod::Vo(xts_obj)),
    adjusted = as.numeric(quantmod::Ad(xts_obj)),
    stringsAsFactors = FALSE
  )
  
# 1) LOCF (앞으로)
x_ohlc <- x_ohlc %>%
  dplyr::mutate(
    open   = zoo::na.locf(open,   na.rm = FALSE),
    high   = zoo::na.locf(high,   na.rm = FALSE),
    low    = zoo::na.locf(low,    na.rm = FALSE),
    close  = zoo::na.locf(close,  na.rm = FALSE),
    volume = zoo::na.locf(volume, na.rm = FALSE)
  )

# 2) NOCB (뒤로: 시작 구간 NA 메우기)
x_ohlc <- x_ohlc %>%
  dplyr::mutate(
    open   = zoo::na.locf(open,   fromLast = TRUE, na.rm = FALSE),
    high   = zoo::na.locf(high,   fromLast = TRUE, na.rm = FALSE),
    low    = zoo::na.locf(low,    fromLast = TRUE, na.rm = FALSE),
    close  = zoo::na.locf(close,  fromLast = TRUE, na.rm = FALSE),
    volume = zoo::na.locf(volume, fromLast = TRUE, na.rm = FALSE)
  )

  
  # --- 4) 네가 원한 "뒤처리" (chgr, pswing, nswing) ---
  # 전일 close / 전일 high / 전일 low
  pcl   <- dplyr::lag(x_ohlc$close)
  phigh <- dplyr::lag(x_ohlc$high)
  plow  <- dplyr::lag(x_ohlc$low)
  
  # chgr: 전일 close 대비 금일 close 변화율(%)
  chgr <- round((x_ohlc$close / pcl - 1) * 100, 1)
  
  # pswing/nswing: 전일 close 대비 전일 high/low 스윙(%)
  pswing <- round((phigh - pcl) / pcl * 100, 1)
  nswing <- round((plow  - pcl) / pcl * 100, 1)
  
  # NA(첫 행) -> 0 처리
  chgr[is.na(chgr)]     <- 0
  pswing[is.na(pswing)] <- 0
  nswing[is.na(nswing)] <- 0
  
  x_ohlc$chgr   <- chgr
  x_ohlc$pswing <- pswing
  x_ohlc$nswing <- nswing
  
  # --- 5) 반환 (네가 지정한 컬럼만 tibble) ---
  tibble::as_tibble(
    x_ohlc[, c("date", "open", "high", "low", "close", "volume", "chgr", "pswing", "nswing")]
  )
  x_ohlc$ema5<-EMA(x_ohlc$close,n=5)
  x_ohlc$ema20<-EMA(x_ohlc$close,n=20)
  x_ohlc$ema50<-EMA(x_ohlc$close,n=50)

  x_ohlc$ema5diff<-x_ohlc$close-x_ohlc$ema5
  x_ohlc$ema20diff<-x_ohlc$close-x_ohlc$ema20
  x_ohlc$ema50diff<-x_ohlc$close-x_ohlc$ema50

  x_ohlc$ema5diffn<-x_ohlc$ema5diff/x_ohlc$close
  x_ohlc$ema5diffn<-(x_ohlc$ema5diff/x_ohlc$close)*100
  x_ohlc$ema20diffn<-(x_ohlc$ema20diff/x_ohlc$close)*100
  x_ohlc$ema50diffn<-(x_ohlc$ema50diff/x_ohlc$close)*100
  
  return(x_ohlc)
}

reorder_gs_sheet <- function(idx_fn, sector_rank) {
  df <- read_sggs_sheet(idx_fn)
  all_cols <- names(df)

  # 1) 섹터 base는 _idx로만 정의
  idx_cols <- grep("_idx$", all_cols, value = TRUE)
  bases <- sub("_idx$", "", idx_cols)

  # 중복 base 방지
  if (any(duplicated(bases))) {
    stop("Duplicate sector bases detected from _idx columns: ",
         paste(unique(bases[duplicated(bases)]), collapse = ", "))
  }

  # 2) rank 길이 검증
  if (length(bases) != length(sector_rank)) {
    warning(paste("SKIP Reorder: Sector count mismatch. Sheet:", length(bases),
                  "Rank:", length(sector_rank)))
    return(NULL)
  }

  # 3) 모든 base에 대해 _wt가 존재하는지 강제 검증 (항상 pair라 했으니)
  need_wt <- paste0(bases, "_wt")
  missing_wt <- need_wt[!need_wt %in% all_cols]
  if (length(missing_wt) > 0) {
    stop("Missing paired _wt columns: ", paste(missing_wt, collapse = ", "))
  }

  # (선택) 현재 시트에서 idx 바로 다음이 wt인지 확인(깨져 있으면 경고)
  pos_idx <- match(paste0(bases, "_idx"), all_cols)
  pos_wt  <- match(paste0(bases, "_wt"),  all_cols)
  not_adj <- bases[which(pos_wt != pos_idx + 1)]
  if (length(not_adj) > 0) {
    warning("Some idx/wt pairs are not adjacent in the current sheet: ",
            paste(not_adj, collapse = ", "),
            " (will still reorder as idx->wt pairs)")
  }

  # 4) rank로 섹터 순서 결정
  ordered_bases <- bases[sector_rank]

  # 5) 핵심: base_idx, base_wt를 항상 2개씩 붙여서 순서 생성
  sector_order <- as.vector(rbind(
    paste0(ordered_bases, "_idx"),
    paste0(ordered_bases, "_wt")
  ))

  # 6) 섹터 컬럼 외 컬럼이 있으면 유지(원본 순서 그대로 앞에 둠)
  sector_set <- as.vector(rbind(paste0(bases, "_idx"), paste0(bases, "_wt")))
  other_cols <- all_cols[!all_cols %in% sector_set]

  final_order <- c(other_cols, sector_order)

  # 7) 재정렬 + 쓰기
  df_sorted <- df %>% dplyr::select(dplyr::any_of(final_order))
  write_sggs_sheet(df_sorted, idx_fn, "A1")

  message(paste0("Success: Reordered '", idx_fn, "' with strict idx/wt pairing."))
}


code<-code_get()
#vline<-0
vvol_wk <- function(jm,year=1,sigmulti=1.8){
  date_start <- Sys.Date()
  date_start <- date_start-year*365
  ohlc_df<- tqk_get(code %>% filter(name== jm) %>% pull('code')->tgt_code,date_start)
  
  ohlc_xts <- xts(ohlc_df[,2:7],ohlc_df$date)
  ohlc_w_xts <- to.weekly(ohlc_xts,name = NULL)
  avg<-mean(ohlc_w_xts$Volume)
  sigma <- sd(ohlc_w_xts$Volume)
  vvol <- avg + sigma*sigmulti
  
  vvol_evt<-index(ohlc_w_xts$Volume[ohlc_w_xts$Volume > vvol])
  vline <-which(index(ohlc_w_xts) %in% vvol_evt)
  assign('vline',vline,envir=.GlobalEnv)
  print(vvol_evt)
  png(filename='test.png')
  chartSeries(ohlc_w_xts,name=jm,TA="addVo();addEMA(4,col='red');addEMA(12,col='green');addLines(v=vline,on=1,col='yellow')")
  dev.off()
  chartSeries(ohlc_w_xts,name=jm,TA="addVo();addEMA(4,col='red');addEMA(12,col='green');addLines(v=vline,on=1,col='yellow')")
  bot$sendPhoto(chat_id,'test.png')
  url_tv <- paste0("https://www.tradingview.com/chart/9ZHcOzZN/?symbol=KRX%3A",code %>% filter(name== jm) %>% pull('scode'))
  bot$sendMessage(chat_id = chat_id, text =url_tv)
  
}

vvol_wu <- function(jm,year=1,sigmulti=1.8){
  date_start <- Sys.Date()
  date_start <- date_start-year*365
  
  getSymbols(jm,src='yahoo',from=date_start)
  ohlc_xts <- get(jm)
  
  ohlc_w_xts <- to.weekly(ohlc_xts,name = NULL)
  avg<-mean(ohlc_w_xts$Volume)
  sigma <- sd(ohlc_w_xts$Volume)
  vvol <- avg + sigma*sigmulti
  
  vvol_evt<-index(ohlc_w_xts$Volume[ohlc_w_xts$Volume > vvol])
  vline <-which(index(ohlc_w_xts) %in% vvol_evt)
  assign('vline',vline,envir=.GlobalEnv)
  print(vvol_evt)
  png(filename='test.png')
  chartSeries(ohlc_w_xts,name=jm,TA="addVo();addEMA(4,col='red');addEMA(12,col='green');addLines(v=vline,on=1,col='yellow')")
  dev.off()
  chartSeries(ohlc_w_xts,name=jm,TA="addVo();addEMA(4,col='red');addEMA(12,col='green');addLines(v=vline,on=1,col='yellow')")
  bot$sendPhoto(chat_id,'test.png')
  url_tv <- paste0("https://www.tradingview.com/chart/9ZHcOzZN/?symbol=",jm)
  bot$sendMessage(chat_id = chat_id, text =url_tv)
}


hello<-function(){
  print("checking update!!")
}

read_gs_idx<-function(gs_sheet_id){

  gs4_auth(email = "coatle0@gmail.com")
  ssid <- "1Edz1EPV6hqBM2tMKSkA3zNmysmugMrAg1u2H3fheXaM"
  test_idx_wt<-read_sheet(ssid,sheet=gs_sheet_id)
  test_idx_wt_lst <- split.default(test_idx_wt,sub(".*_","",names(test_idx_wt)))
  test_wt <- test_idx_wt_lst[[2]]
  test_idx <- test_idx_wt_lst[[1]]
  #test_ref <- test_idx_wt_lst[[2]]

  kweight_lst<-lapply(test_wt,function(x) x[!is.na(x)])
  ksmb_lst<-lapply(test_idx, function(x) x[!is.na(x)])
  #kref_lst<-lapply(test_ref, function(x) x[!is.na(x)])
  #return(list(ksmb_lst,kweight_lst,kref_lst))
  return(list(ksmb_lst,kweight_lst))
}

# index jm read from googlesheet for mybiz
read_gs_idx2<-function(gs_sheet_id){

  gs4_auth(email = "coatle0@gmail.com")
  ssid <- "1Edz1EPV6hqBM2tMKSkA3zNmysmugMrAg1u2H3fheXaM"
  test_idx_wt<-read_sheet(ssid,sheet=gs_sheet_id)
  test_idx_wt_lst <- split.default(test_idx_wt,sub(".*_","",names(test_idx_wt)))
  test_wt <- test_idx_wt_lst[[3]]
  test_idx <- test_idx_wt_lst[[1]]
  test_ref <- test_idx_wt_lst[[2]]

  kweight_lst<-lapply(test_wt,function(x) x[!is.na(x)])
  ksmb_lst<-lapply(test_idx, function(x) x[!is.na(x)])
  kref_lst<-lapply(test_ref, function(x) x[!is.na(x)])

  return(list(ksmb_lst,kweight_lst,kref_lst))
  #return(list(ksmb_lst,kweight_lst))
}

# realtime jm read from googlesheet for realtime
read_rtgs_idx<-function(gs_sheet_id){

  gs4_auth(email = "coatle0@gmail.com")
  ssid <- "1GWW0Q1RgMNAvSG7S4OyrbXSpcSHDnMSmd2uTsmZyJJE"
  test_idx_wt<-read_sheet(ssid,sheet=gs_sheet_id)
  test_idx_wt_lst <- split.default(test_idx_wt,sub(".*_","",names(test_idx_wt)))
  test_wt <- test_idx_wt_lst[[2]]
  test_idx <- test_idx_wt_lst[[1]]
  #test_ref <- test_idx_wt_lst[[2]]

  kweight_lst<-lapply(test_wt,function(x) x[!is.na(x)])
  ksmb_lst<-lapply(test_idx, function(x) x[!is.na(x)])
  #kref_lst<-lapply(test_ref, function(x) x[!is.na(x)])
  #return(list(ksmb_lst,kweight_lst,kref_lst))
  return(list(ksmb_lst,kweight_lst))
}

# asset jm read from googlesheet for shield
read_asgs_idx<-function(gs_sheet_id){

  gs4_auth(email = "coatle0@gmail.com")
  ssid <- "1M0LjBg2tPZprA-BIvsOZXjNPyK_gKm4pY4Ns93gvgJo"
  test_idx_wt<-read_sheet(ssid,sheet=gs_sheet_id)
  test_idx_wt_lst <- split.default(test_idx_wt,sub(".*_","",names(test_idx_wt)))
  test_wt <- test_idx_wt_lst[[2]]
  test_idx <- test_idx_wt_lst[[1]]
  #test_ref <- test_idx_wt_lst[[2]]

  kweight_lst<-lapply(test_wt,function(x) x[!is.na(x)])
  ksmb_lst<-lapply(test_idx, function(x) x[!is.na(x)])
  #kref_lst<-lapply(test_ref, function(x) x[!is.na(x)])
  #return(list(ksmb_lst,kweight_lst,kref_lst))
  return(list(ksmb_lst,kweight_lst))
}

# asset jm read from googlesheet for BGD
read_bgdgs_idx<-function(gs_sheet_id){

  gs4_auth(email = "coatle0@gmail.com")
  ssid <- "1GMlAwU5R5ikgdEedvSRqkzToj6T1iPhcfs5LbShtLro"
  test_idx_wt<-read_sheet(ssid,sheet=gs_sheet_id)
  test_idx_wt_lst <- split.default(test_idx_wt,sub(".*_","",names(test_idx_wt)))
  test_wt <- test_idx_wt_lst[[2]]
  test_idx <- test_idx_wt_lst[[1]]
  #test_ref <- test_idx_wt_lst[[2]]

  kweight_lst<-lapply(test_wt,function(x) x[!is.na(x)])
  ksmb_lst<-lapply(test_idx, function(x) x[!is.na(x)])
  #kref_lst<-lapply(test_ref, function(x) x[!is.na(x)])
  #return(list(ksmb_lst,kweight_lst,kref_lst))
  return(list(ksmb_lst,kweight_lst))
}

read_asgs_sheet<-function(gs_sheet_id){

  gs4_auth(email = "coatle0@gmail.com")
  ssid <- "1M0LjBg2tPZprA-BIvsOZXjNPyK_gKm4pY4Ns93gvgJo"
  test_idx_wt<-read_sheet(ssid,sheet=gs_sheet_id)

  return(test_idx_wt)
}

read_rtgs_sheet<-function(gs_sheet_id){

  gs4_auth(email = "coatle0@gmail.com")

  ssid <- "1GWW0Q1RgMNAvSG7S4OyrbXSpcSHDnMSmd2uTsmZyJJE"
  test_idx_wt<-read_sheet(ssid,sheet=gs_sheet_id)

  return(test_idx_wt)
}

read_sggs_sheet<-function(gs_sheet_id){

  gs4_auth(email = "coatle0@gmail.com")

  ssid <- "1Edz1EPV6hqBM2tMKSkA3zNmysmugMrAg1u2H3fheXaM"
  test_idx_wt<-read_sheet(ssid,sheet=gs_sheet_id)

  return(test_idx_wt)
}

read_bgdgs_sheet<-function(gs_sheet_id){

  gs4_auth(email = "coatle0@gmail.com")

  ssid <- "1GMlAwU5R5ikgdEedvSRqkzToj6T1iPhcfs5LbShtLro"
  test_idx_wt<-read_sheet(ssid,sheet=gs_sheet_id)

  return(test_idx_wt)
}


write_asgs_sheet<-function(tgt_df,tgt_sht,cell_org){

  gs4_auth(email = "coatle0@gmail.com")
  ssid <- "1M0LjBg2tPZprA-BIvsOZXjNPyK_gKm4pY4Ns93gvgJo"
  range_clear(ssid,sheet=tgt_sht)
  sheet_nm <- tgt_sht
  range_write(ssid,tgt_df,range=cell_org,col_names = TRUE,sheet = tgt_sht)
}

write_rtgs_sheet<-function(tgt_df,tgt_sht,cell_org){

  gs4_auth(email = "coatle0@gmail.com")
  ssid <- "1GWW0Q1RgMNAvSG7S4OyrbXSpcSHDnMSmd2uTsmZyJJE"
  range_clear(ssid,sheet=tgt_sht)
  sheet_nm <- tgt_sht
  range_write(ssid,tgt_df,range=cell_org,col_names = TRUE,sheet = tgt_sht)
}

write_sggs_sheet<-function(tgt_df,tgt_sht,cell_org){

  gs4_auth(email = "coatle0@gmail.com")
  ssid <- "1Edz1EPV6hqBM2tMKSkA3zNmysmugMrAg1u2H3fheXaM"
  range_clear(ssid,sheet=tgt_sht)
  sheet_nm <- tgt_sht
  range_write(ssid,tgt_df,range=cell_org,col_names = TRUE,sheet = tgt_sht)
}

write_bgdgs_sheet<-function(tgt_df,tgt_sht,cell_org){

  gs4_auth(email = "coatle0@gmail.com")
  ssid <- "1GMlAwU5R5ikgdEedvSRqkzToj6T1iPhcfs5LbShtLro"
  range_clear(ssid,sheet=tgt_sht)
  sheet_nm <- tgt_sht
  range_write(ssid,tgt_df,range=cell_org,col_names = TRUE,sheet = tgt_sht)
}


add_asgs_sheet<-function(tgt_df,tgt_sht,cell_org){

  gs4_auth(email = "coatle0@gmail.com")
  ssid <- "1M0LjBg2tPZprA-BIvsOZXjNPyK_gKm4pY4Ns93gvgJo"
  sheet_nm <- tgt_sht
  range_write(ssid,tgt_df,range=cell_org,col_names = TRUE,sheet = tgt_sht)
}

add_rtgs_sheet<-function(tgt_df,tgt_sht,cell_org){

  gs4_auth(email = "coatle0@gmail.com")
  ssid <- "1GWW0Q1RgMNAvSG7S4OyrbXSpcSHDnMSmd2uTsmZyJJE"
  sheet_nm <- tgt_sht
  range_write(ssid,tgt_df,range=cell_org,col_names = TRUE,sheet = tgt_sht)
}

add_sggs_sheet<-function(tgt_df,tgt_sht,cell_org){

  gs4_auth(email = "coatle0@gmail.com")
  ssid <- "1Edz1EPV6hqBM2tMKSkA3zNmysmugMrAg1u2H3fheXaM"
  sheet_nm <- tgt_sht
  range_write(ssid,tgt_df,range=cell_org,col_names = TRUE,sheet = tgt_sht)
}

add_bgdgs_sheet<-function(tgt_df,tgt_sht,cell_org){

  gs4_auth(email = "coatle0@gmail.com")
  ssid <- "1GMlAwU5R5ikgdEedvSRqkzToj6T1iPhcfs5LbShtLro"
  sheet_nm <- tgt_sht
  range_write(ssid,tgt_df,range=cell_org,col_names = TRUE,sheet = tgt_sht)
}


ksky_lfcy2 <- function(ref_date,th_date){
  sheet_num <- 'ksky_lfcy_viz'
  sheet_ema <- 'ksky_lfcy_ema'
  sheet_num_sep <- 'ksky_lfcy_viz_sep'
  sheet_num_sep2 <- 'ksky_lfcy_viz_sep2'
  start_date <- ref_date
  
  
  idx_gs_lst <- read_gs_idx('kr_idx')
  kweight_lst<-idx_gs_lst[[2]]
  
  ksmb_lst<-idx_gs_lst[[1]]
  
  kidx_xts<-lapply(ksmb_lst,function(y){print(y);lapply(y,function(x){ ifelse(!exists(x,envir=ktickerData),
                                                                              {tqk_code<-code[match(x,code$name),3]$code;yahoo_code<-paste0(tqk_code,".KQ");
                                                                              temp<-tryCatch(expr= tqk_get(tqk_code,from=start_date),
                                                                                             error = function(e) { print(paste0(x," new jm, using yahoo"));get_yahoo<-tq_get(yahoo_code, get = "stock.prices", from = start_date);return(get_yahoo[,2:7])},
                                                                                             warning = function(w) { print(paste0(x," warning, using yahoo"));get_yahoo<-tq_get(yahoo_code, get = "stock.prices", from = start_date);return(get_yahoo[,2:7])}  );
                                                                              assign(x,xts(temp[,2:6],temp$date),envir=ktickerData)},print(paste0(x,"exitsts")))})})
  
  
  ref_prices=lapply(ksmb_lst,function(x) do.call(cbind,lapply(x,function(x) coredata(Cl(get(x,envir=ktickerData)[ref_date])))))
  
  th_prices=lapply(ksmb_lst,function(x) do.call(cbind,lapply(x,function(x) coredata(Cl(get(x,envir=ktickerData)[th_date])))))
  ref_pf = mapply(function(X,Y){X/Y}, X=kweight_lst,Y=ref_prices,SIMPLIFY=F)
  th_pf =  mapply(function(X,Y){X/Y}, X=kweight_lst,Y=th_prices,SIMPLIFY=F)
  #list close
  prices_run=lapply(ksmb_lst, function(x) do.call(cbind,lapply(x,function(x){print(x); coredata(Cl(get(x,envir = ktickerData)))})))
  #list separated jm
  prices_run_ind = mapply(function(X,Y,Z){ as.data.frame(sweep(X,2,Y,FUN="/")*100) %>% set_names(Z)},X=prices_run,Y=ref_prices,Z=ksmb_lst)
  prices_run_ind_th = mapply(function(X,Y,Z){ as.data.frame(sweep(X,2,Y,FUN="/")*100) %>% set_names(Z)},X=prices_run,Y=th_prices,Z=ksmb_lst)
    #array idx
  prices_run_idx = mapply(function(X,Y){X %*% as.numeric(Y)},X=prices_run,Y=ref_pf)
  
  prices_run_th = mapply(function(X,Y){X %*% as.numeric(Y)},X=prices_run,Y=th_pf)
  #array sort
  prices_run_idx_sort<-prices_run_idx[,order(colSums(tail(prices_run_idx,n=1)),decreasing = T)]
  #price run with th_date
  prices_run_th_sort<-prices_run_th[,order(colSums(tail(prices_run_th,n=1)),decreasing = T)]
  
  prun_idx_sort_ema5 <- apply(prices_run_idx_sort,2, function(x) EMA(x,n=5))
  prun_idx_sort_ema20 <- apply(prices_run_idx_sort,2, function(x) EMA(x,n=20))
  
  diff_df5 = prices_run_idx_sort - prun_idx_sort_ema5
  diff_df20 = prices_run_idx_sort - prun_idx_sort_ema20
  
  diffn_df5 = (diff_df5/prices_run_idx_sort)*100
  diffn_df20 = (diff_df20/prices_run_idx_sort)*100
  
  
  #add EMA to index
  
  colnames(diffn_df5)<-paste0(colnames(prun_idx_sort_ema5),'_diffn_ema5')
  colnames(diffn_df20)<-paste0(colnames(prun_idx_sort_ema20),'_diffn_ema20')
  
  #calculate EMA with th
  
  prun_th_sort_ema5 <- apply(prices_run_th_sort,2, function(x) EMA(x,n=5))
  prun_th_sort_ema20 <- apply(prices_run_th_sort,2, function(x) EMA(x,n=20))
  
  diff_th_df5 = prices_run_th_sort - prun_th_sort_ema5
  diff_th_df20 = prices_run_th_sort - prun_th_sort_ema20
  
  diffn_th_df5 = (diff_th_df5/prices_run_th_sort)*100
  diffn_th_df20 = (diff_th_df20/prices_run_th_sort)*100
  
  
  #add EMA to index
  
  colnames(diffn_th_df5)<-paste0(colnames(prun_th_sort_ema5),'_diffn_ema5')
  colnames(diffn_th_df20)<-paste0(colnames(prun_th_sort_ema20),'_diffn_ema20')
  
  
  
  df_temp <- bind_cols(prices_run_idx_sort,diffn_df5,diffn_df20)
  df_temp_th <- bind_cols(prices_run_th_sort,diffn_th_df5,diffn_th_df20)
  df_reloc <- data.frame()
  df_reloc_th <- data.frame()
  
  col_len<-dim(prices_run_idx_sort)[2]
  
  #dataframe for diffn_ema5 diffn_ema20 from ref_date
  for (i in 1:col_len) {
    if(i==1) df_reloc <- df_temp[,c(i,i+col_len,i+col_len*2)]
    else    df_reloc<-data.frame(df_reloc,df_temp[,c(i,i+col_len,i+col_len*2)])
  }
  
  for (i in 1:col_len) {
    if(i==1) df_reloc_th <- df_temp_th[,c(i,i+col_len,i+col_len*2)]
    else    df_reloc_th <-data.frame(df_reloc_th,df_temp_th[,c(i,i+col_len,i+col_len*2)])
  }
  
  
  
  #bind idx and ind jm
  sector_rank <- order(colSums(tail(prices_run_idx,n=1)),decreasing = T)
  df_idx_ind <- data.frame()
  
  for (i in 1:col_len) {
    ind_df<- prices_run_ind[[sector_rank[i]]]
    ind_df_order <- order(colSums(tail(ind_df,n=1)),decreasing = T)
    ind_df_sort <-ind_df[,ind_df_order]


    if(i==1) df_idx_ind <- data.frame(df_temp[,i],data.frame(ind_df_sort[,1:4]))
    else    df_idx_ind<-data.frame(df_idx_ind,df_temp[,i],data.frame(ind_df_sort[,1:4]))
    
  }
  
  df_idx_ind_th <- data.frame()
  sector_rank <- order(colSums(tail(prices_run_th,n=1)),decreasing = T)
  
  for (i in 1:col_len) {
    ind_df<- prices_run_ind_th[[sector_rank[i]]]
    ind_df_order <- order(colSums(tail(ind_df,n=1)),decreasing = T)
    ind_df_sort <-ind_df[,ind_df_order]
    print(i)
    if(i==1) df_idx_ind_th <- data.frame(df_temp_th[,i],data.frame(ind_df_sort[,1:4]))
    else    df_idx_ind_th<-data.frame(df_idx_ind_th,df_temp_th[,i],data.frame(ind_df_sort[,1:4]))
    
  }
  
  
  
  prices_run.xts <-xts(prices_run_idx_sort,index(get(ksmb_lst[[1]][1],envir=ktickerData)))[paste0(ref_date,'::')]
  
  prices_run_th.xts <- xts(df_reloc_th,index(get(ksmb_lst[[1]][1],envir=ktickerData)))
  
  prices_run_th.xts <- prices_run_th.xts[paste0(th_date,'/')]
  
  #colnames(prices_run.xts)<- names(ksmb_lst)
  prices_run.df<-data.frame(date=index(prices_run.xts),coredata(prices_run.xts))
  
  #price run 
  prun_ema.df<-data.frame(date=index(prices_run.xts),coredata(df_reloc))
  
  prun_ema_th.df<-data.frame(date=index(prices_run_th.xts),coredata(prices_run_th.xts))
  
  prun_idx_ind_th_xts <- xts(df_idx_ind_th,index(prices_run.xts))
  
  prun_idx_ind_th_df <- data.frame(date=index(prun_idx_ind_th_xts[paste0(th_date,'/')]),
                                   coredata(prun_idx_ind_th_xts[paste0(th_date,'/')]))

  

  prun_idx_ind_df <- data.frame(date=index(prices_run.xts),df_idx_ind)
  prun_idx_ind_th_xts <- xts(df_idx_ind_th,index(prices_run.xts))

  gs4_auth(email = "coatle0@gmail.com")
  ssid <- "1Edz1EPV6hqBM2tMKSkA3zNmysmugMrAg1u2H3fheXaM"
  range_clear(ssid,sheet=sheet_num)
  range_write(ssid,prices_run.df,range="A1",col_names = TRUE,sheet = sheet_num)
  range_clear(ssid,sheet=sheet_num,range="I1:BO250")
  range_write(ssid,prun_ema.df,range="I1",col_names = TRUE,sheet = sheet_num)
  
  range_clear(ssid,sheet=sheet_ema)
  range_write(ssid,prun_ema_th.df,range="A1",col_names = TRUE,sheet = sheet_ema)
  
  
  
  range_clear(ssid,sheet=sheet_num_sep)
  range_write(ssid,prun_idx_ind_df,range="A1",col_names = TRUE,sheet = sheet_num_sep)
  
  range_clear(ssid,sheet=sheet_num_sep2)
  range_write(ssid,prun_idx_ind_th_df,range="A1",col_names = TRUE,sheet = sheet_num_sep2)
  
}

#function for usky update


usky_lfcy2 <- function(ref_date,th_date){
  
  idx_fn <- 'us_idx'
  #read idx and weight
  idx_gs_lst <- read_gs_idx(idx_fn)
  weight_lst<-idx_gs_lst[[2]]
  
  smb_lst<-idx_gs_lst[[1]]
  
  fetch_yahoo_safe <- function(tickers, st_date, env) {
    failed <- character(0)
    
    for (tkr in unique(tickers)) {
      print(tkr)
      
      ok <- tryCatch({
        suppressWarnings(
          getSymbols(Symbols = tkr, src = "yahoo", from = st_date , env = env, auto.assign = TRUE)
        )
        TRUE
      }, error = function(e) FALSE)
      
      if (!ok) failed <- c(failed, tkr)
    }
    
    list(failed = unique(failed))
  }
  #get ohlc from yahoo with ticker check
  failed_tickers = fetch_yahoo_safe(unlist(smb_lst),ref_date,tickerData)
  failed_tickers <- failed_tickers$failed
  
  if (length(failed_tickers) > 0) {
    message(
      "[fetch_yahoo_safe] failed tickers: ",
      paste(failed_tickers, collapse = ", ")
    )
  }
  
  #휴일일 경우 다음번 첫 거래일 사용
  get_common_ref_trade_date <- function(ref_date, env=tickerData) {
    # 아무 xts 하나만 써도 됨 (공통 캘린더 가정)
    sample_tkr <- ls(envir = env)[1]
    x <- get(sample_tkr, envir = env)
    
    idx <- index(x)
    d <- idx[idx >= as.Date(ref_date)]
    
    if (length(d) == 0) return(NA)
    d[1]
  }
  ref_trade_date <- get_common_ref_trade_date(ref_date, tickerData)
  th_trade_date <- get_common_ref_trade_date(th_date, tickerData)
  
  is_new_ipo <- function(tkr, ref_trade_date, env = tickerData) {
    # 1) 아예 데이터 객체가 없는 경우
    if (!exists(tkr, envir = env)) return(TRUE)
    
    x <- get(tkr, envir = env)
    
    # 2) 공통 기준 거래일에 row 자체가 없는 경우
    if (NROW(x[ref_trade_date]) == 0) return(TRUE)
    
    # 3) 값은 있는데 가격이 NA인 경우
    px <- as.numeric(Ad(x[ref_trade_date]))
    if (is.na(px)) return(TRUE)
    
    FALSE
  }
  
  #신규 IPO 종목 걸러내기기
  detect_new_ipo <- function(smb_lst, ref_trade_date, env=tickerData) {
    res <- list()
    
    for (i in seq_along(smb_lst)) {
      sector <- names(smb_lst)[i]
      tickers <- smb_lst[[i]]
      
      flag <- sapply(tickers, is_new_ipo,
                     ref_trade_date = ref_trade_date,
                     env = env)
      
      if (any(flag)) {
        res[[sector]] <- tickers[flag]
      }
    }
    
    res
  }
  new_ipo_map <- detect_new_ipo(smb_lst, ref_trade_date, tickerData)
  
  if (length(new_ipo_map) > 0) {
    message("🚨 신규 IPO / 기준일 데이터 미존재 종목 발견")
    
    for (s in names(new_ipo_map)) {
      message(" - [", s, "] ", paste(new_ipo_map[[s]], collapse = ", "))
    }
    
    stop("⛔ smb_lst를 수정한 뒤 다시 실행하세요.")
  }
  
  ref_prices=lapply(smb_lst,function(x) do.call(cbind,lapply(x,function(x) coredata(Ad(get(x,envir=tickerData)[ref_trade_date])))))
  th_prices=lapply(smb_lst,function(x) do.call(cbind,lapply(x,function(x) coredata(Ad(get(x,envir=tickerData)[th_trade_date])))))
  ref_pf = mapply(function(X,Y){X/Y}, X=weight_lst,Y=ref_prices)
  th_pf = mapply(function(X,Y){X/Y}, X=weight_lst,Y=th_prices)
  
  #list close
  prices_run=lapply(smb_lst, function(x) do.call(cbind,lapply(x,function(x){ print(x);coredata(Ad(get(x,envir = tickerData)))})))
  #list separated jm
  prices_run_ind = mapply(function(X,Y,Z){ as.data.frame(sweep(X,2,Y,FUN="/")*100) %>% set_names(Z)},X=prices_run,Y=ref_prices,Z=smb_lst)
  prices_run_ind_th = mapply(function(X,Y,Z){ as.data.frame(sweep(X,2,Y,FUN="/")*100) %>% set_names(Z)},X=prices_run,Y=th_prices,Z=smb_lst)
  
  #array idx
  prices_run_idx = mapply(function(X,Y){ print(dim(X)); X %*% as.numeric(Y)},X=prices_run,Y=ref_pf)
  prices_run_th = mapply(function(X,Y){ print(dim(X)); X %*% as.numeric(Y)},X=prices_run,Y=th_pf)
  
  
  #array sort
  prices_run_idx_sort<-prices_run_idx[,order(colSums(tail(prices_run_idx,n=1)),decreasing = T)]
  
  prices_run_th_sort<-prices_run_th[,order(colSums(tail(prices_run_th,n=1)),decreasing = T)]
  
  #cal ema for idx
  prun_idx_sort_ema5 <- apply(prices_run_idx_sort,2, function(x) EMA(x,n=5))
  prun_idx_sort_ema20 <- apply(prices_run_idx_sort,2, function(x) EMA(x,n=20))
  #prun_idx_sort_ema50 <- apply(prices_run_idx_sort,2, function(x) EMA(x,n=50))
  
  diffn_df5 <- ((prices_run_idx_sort-prun_idx_sort_ema5)/prun_idx_sort_ema5)*100
  diffn_df20 <- ((prices_run_idx_sort-prun_idx_sort_ema20)/prun_idx_sort_ema5)*100
  #add EMA to index
  
  colnames(diffn_df5)<-paste0(colnames(prun_idx_sort_ema5),'_diffn_ema5')
  colnames(diffn_df20)<-paste0(colnames(prun_idx_sort_ema20),'_diffn_ema20')
  
  #cal ema for th
  prun_th_sort_ema5 <- apply(prices_run_th_sort,2, function(x) EMA(x,n=5))
  prun_th_sort_ema20 <- apply(prices_run_th_sort,2, function(x) EMA(x,n=20))
  #prun_th_sort_ema50 <- apply(prices_run_th_sort,2, function(x) EMA(x,n=50))
  
  diffn_df_th5 <- ((prices_run_th_sort-prun_th_sort_ema5)/prun_th_sort_ema5)*100
  diffn_df_th20 <- ((prices_run_th_sort-prun_th_sort_ema20)/prun_th_sort_ema5)*100
  #add EMA to index
  
  colnames(diffn_df_th5)<-paste0(colnames(prun_th_sort_ema5),'_diffn_ema5')
  colnames(diffn_df_th20)<-paste0(colnames(prun_th_sort_ema20),'_diffn_ema20')
  
  df_temp <- bind_cols(prices_run_idx_sort,diffn_df5,diffn_df20)
  df_temp_th <- bind_cols(prices_run_th_sort,diffn_df_th5,diffn_df_th20)
  df_reloc <- data.frame()
  df_reloc_th <- data.frame()
  
  col_len<-dim(prices_run_idx_sort)[2]
  
  #dataframe for diffn_ema5 diffn_ema20 from ref_date  
  for (i in 1:col_len) {
    if(i==1) df_reloc <- df_temp[,c(i,i+col_len,i+col_len*2)]
    else    df_reloc<-data.frame(df_reloc,df_temp[,c(i,i+col_len,i+col_len*2)])
  }
  
  for (i in 1:col_len) {
    if(i==1) df_reloc_th <- df_temp_th[,c(i,i+col_len,i+col_len*2)]
    else    df_reloc_th <-data.frame(df_reloc_th,df_temp_th[,c(i,i+col_len,i+col_len*2)])
  }
  
  
  #bind idx and ind jm
  sector_rank <- order(colSums(tail(prices_run_idx,n=1)),decreasing = T)
  df_idx_ind <- data.frame()
  
  for (i in 1:col_len) {
    ind_df<- prices_run_ind[[sector_rank[i]]]
    ind_df_order <- order(colSums(tail(ind_df,n=1)),decreasing = T)
    ind_df_sort <-ind_df[,ind_df_order]
    
    if(i==1) df_idx_ind <- data.frame(df_temp[,i],data.frame(ind_df_sort[,1:4]))
    else    df_idx_ind<-data.frame(df_idx_ind,df_temp[,i],data.frame(ind_df_sort[,1:4]))
    
  }
  sector_rank <- order(colSums(tail(prices_run_th,n=1)),decreasing = T)
  df_idx_ind_th <- data.frame()
  
  for (i in 1:col_len) {
    ind_df<- prices_run_ind_th[[sector_rank[i]]]
    ind_df_order <- order(colSums(tail(ind_df,n=1)),decreasing = T)
    ind_df_sort <-ind_df[,ind_df_order]
    print(i)
    if(i==1) df_idx_ind_th <- data.frame(df_temp_th[,i],data.frame(ind_df_sort[,1:4]))
    else    df_idx_ind_th<-data.frame(df_idx_ind_th,df_temp_th[,i],data.frame(ind_df_sort[,1:4]))
    
  }
  
  
  prices_run.xts <-xts(prices_run_idx_sort,index(get(smb_lst[[1]][1],envir=tickerData)))[paste0(ref_date,'::')]
  
  prices_run_th.xts <- xts(df_reloc_th,index(get(smb_lst[[1]][1],envir=tickerData)))
  
  prices_run_th.xts <- prices_run_th.xts[paste0(th_date,'/')]
  
  
  #colnames(prices_run.xts)<- names(ksmb_lst)
  prices_run.df<-data.frame(date=index(prices_run.xts),coredata(prices_run.xts))
  
  #prun_ema.df<-data.frame(date=index(tail(prices_run.xts,20)),tail(df_reloc,20))
  prun_ema.df<-data.frame(date=index(prices_run.xts),coredata(df_reloc))
  
  prun_ema_th.df<-data.frame(date=index(prices_run_th.xts),coredata(prices_run_th.xts))
  
  
  
  prun_idx_ind_df <- data.frame(date=index(prices_run.xts),df_idx_ind)
  prun_idx_ind_th_xts <- xts(df_idx_ind_th,index(prices_run.xts))
  prun_idx_ind_th_df <- data.frame(date=index(prun_idx_ind_th_xts[paste0(th_date,'/')]),
                                   coredata(prun_idx_ind_th_xts[paste0(th_date,'/')]))
  
  gs4_auth(email = "coatle0@gmail.com")
  ssid <- "1Edz1EPV6hqBM2tMKSkA3zNmysmugMrAg1u2H3fheXaM"
  
  write_sggs_sheet(prices_run.df,'usky_lfcy_viz','A1')
  
  range_clear(ssid,sheet='usky_lfcy_viz',range="I1:AZ200")
  
  add_sggs_sheet(prun_ema.df,'usky_lfcy_viz','I1')
  
  write_sggs_sheet(prun_ema_th.df,'usky_lfcy_ema','A1')
  
  write_sggs_sheet(prun_idx_ind_df,'usky_lfcy_viz_sep','A1')
  write_sggs_sheet(prun_idx_ind_th_df,'usky_lfcy_viz_sep2','A1')
  
  
}


#function for udpate sheets
#function for udpate sheets
update_kidx <- function(ref_date,sheet_num,idx_fn,start_date){

  idx_gs_lst <- read_gs_idx(idx_fn)
  kweight_lst<-idx_gs_lst[[2]]

  ksmb_lst<-idx_gs_lst[[1]]

  kidx_xts<-lapply(ksmb_lst,function(y){print(y);lapply(y,function(x){ ifelse(!exists(x,envir=ktickerData),
                                                                              {tqk_code<-code[match(x,code$name),3]$code;yahoo_code<-paste0(tqk_code,".KQ");
                                                                              temp<-tryCatch(expr= tqk_get(tqk_code,from=start_date),
                                                                                             error = function(e) { print(paste0(x," new jm, using yahoo"));get_yahoo<-tq_get(yahoo_code, get = "stock.prices", from = start_date);return(get_yahoo[,2:7])},
                                                                                             warning = function(w) { print(paste0(x," warning, using yahoo"));get_yahoo<-tq_get(yahoo_code, get = "stock.prices", from = start_date);return(get_yahoo[,2:7])}  );
                                                                              assign(x,xts(temp[,2:6],temp$date),envir=ktickerData)},print(paste0(x,"exitsts")))})})


  ref_prices=lapply(ksmb_lst,function(x) do.call(cbind,lapply(x,function(x) coredata(Cl(get(x,envir=ktickerData)[ref_date])))))
  ref_pf = mapply(function(X,Y){X/Y}, X=kweight_lst,Y=ref_prices,SIMPLIFY=F)

  prices_run=lapply(ksmb_lst, function(x) do.call(cbind,lapply(x,function(x){print(x); coredata(Cl(get(x,envir = ktickerData)))})))
  prices_run_idx = mapply(function(X,Y){X %*% as.numeric(Y)},X=prices_run,Y=ref_pf)

  prices_run_idx[,grepl('spd',colnames(prices_run_idx),fixed=T)]<-prices_run_idx[,grepl('spd',colnames(prices_run_idx),fixed=T)]+100

  prices_run_idx_sort<-prices_run_idx[,order(colSums(tail(prices_run_idx,n=1)),decreasing = T)]

  top4_sub60_prices_run<-tail(prices_run_idx_sort[,1:4],n=60)
  top4_sub60_idx <-tail(index(get(ksmb_lst[[1]][1],envir=ktickerData)),n=60)

  top4_sub60_prices_run_nml=sweep(top4_sub60_prices_run*100,2,unlist(top4_sub60_prices_run[1,]),"/")

  top_sub60_prices_run.df<-data.frame(date=top4_sub60_idx,top4_sub60_prices_run_nml)


  top4_sub20_prices_run<-tail(prices_run_idx_sort[,1:4],n=20)
  top4_sub20_idx <-tail(index(get(ksmb_lst[[1]][1],envir=ktickerData)),n=20)
  top4_sub20_prices_run_nml=sweep(top4_sub20_prices_run*100,2,unlist(top4_sub20_prices_run[1,]),"/")

  top_sub20_prices_run.df<-data.frame(date=top4_sub20_idx,top4_sub20_prices_run_nml)


  sector_rank <- order(colSums(tail(prices_run_idx,n=1)),decreasing = T)
  print('sector rank')
  print(sector_rank)

  prices_run.xts <-xts(prices_run_idx_sort,index(get(ksmb_lst[[1]][1],envir=ktickerData)))[paste0(ref_date,'::')]


  #colnames(prices_run.xts)<- names(ksmb_lst)
  prices_run.df<-data.frame(date=index(prices_run.xts),coredata(prices_run.xts))

  gs4_auth(email = "coatle0@gmail.com")
  ssid <- "1Edz1EPV6hqBM2tMKSkA3zNmysmugMrAg1u2H3fheXaM"
  range_clear(ssid,sheet=sheet_num)
  range_write(ssid,tail(prices_run.df,n=200),range="A1",col_names = TRUE,sheet = sheet_num)

#  if(sheet_num== 'kidx-Q'){
#    range_write(ssid,top_sub60_prices_run.df,range="Z1",col_names = TRUE,sheet = sheet_num)
#
#  }else {
#    range_write(ssid,top_sub20_prices_run.df,range="Z1",col_names = TRUE,sheet = sheet_num)
#  }

  return(sector_rank)

}


update_ksep <- function(ref_date,sheet_num,idx_fn,start_date,sector_rank){
  idx_gs_lst <- read_gs_idx(idx_fn)
  kweight_lst<-idx_gs_lst[[2]]

  ksmb_lst<-idx_gs_lst[[1]]

  #adopt sector ranking
  kweight_lst<-kweight_lst[sector_rank]

  ksmb_lst<-ksmb_lst[sector_rank]

  kidx_xts<-lapply(ksmb_lst,function(y){print(y);lapply(y,function(x){ ifelse(!exists(x,envir=ktickerData),
                                                                              {tqk_code<-code[match(x,code$name),3]$code;yahoo_code<-paste0(tqk_code,".KQ");
                                                                              temp<-tryCatch(expr= tqk_get(tqk_code,from=start_date),
                                                                                             error = function(e) { print(paste0(x," new jm, using yahoo"));get_yahoo<-tq_get(yahoo_code, get = "stock.prices", from = start_date);return(get_yahoo[,2:7])},
                                                                                             warning = function(w) { print(paste0(x," warning, using yahoo"));get_yahoo<-tq_get(yahoo_code, get = "stock.prices", from = start_date);return(get_yahoo[,2:7])}  );
                                                                              assign(x,xts(temp[,2:6],temp$date),envir=ktickerData)},print(paste0(x,"exitsts")))})})



  #kidx_xts<-lapply(ksmb_lst,function(y){print(y);lapply(y,function(x){ ifelse(!exists(x,envir=ktickerData),{temp = tqk_get(code[match(x,code$name),3]$code,from=start_date); assign(x,xts(temp[,2:6],temp$date),envir=ktickerData)},print(paste0(x,"exists")))})})
  ref_prices=lapply(ksmb_lst,function(x) do.call(cbind,lapply(x,function(x) coredata(Cl(get(x,envir=ktickerData)[ref_date])))))
  #ref_pf = mapply(function(X,Y){X/Y}, X=kweight_lst,Y=ref_prices)

  prices_run=lapply(ksmb_lst, function(x) do.call(cbind,lapply(x,function(x) coredata(Cl(get(x,envir = ktickerData))))))
  prices_run_normal = mapply(function(X,Y,Z){as.data.frame(sweep(X,2,Y,FUN="/")*100) %>% set_names(Z)},X=prices_run,Y=ref_prices,Z=ksmb_lst)
  # get top 3 performer
  prices_run_idx_sort <-lapply(prices_run_normal, function(x) x[,order(colSums(tail(x,n=1)),decreasing=T)[1:3]])
  prices_run.xts <-lapply(prices_run_idx_sort,function(x){xts(x,index(get(ksmb_lst[[1]][1],envir=ktickerData)))[paste0(ref_date,'::')]})
  names(prices_run.xts) <- c()

  prices_run.mrg<-do.call(merge,prices_run.xts)
  #prices_run.top8 <-prices_run.mrg[,order(colSums(tail(prices_run.mrg)),decreasing = T)[1:8]]


  #prices_run.df<-do.call(cbind,lapply(prices_run.xts,function(x){data.frame(date=index(x),coredata(x))}))
  prices_run.df<-data.frame(date=index(prices_run.mrg),coredata(prices_run.mrg))



  gs4_auth(email = "coatle0@gmail.com")
  ssid <- "1Edz1EPV6hqBM2tMKSkA3zNmysmugMrAg1u2H3fheXaM"
  range_clear(ssid,sheet=sheet_num)
  range_write(ssid,prices_run.df,range="A1",col_names = TRUE,sheet = sheet_num)

}


update_myidx <- function(kidx_start,data_start,qtr_start,week_start,reversal_start){
  #read index ticker and weight list
  # update yearly idx
  sheet_num = 'kidx-Q'
  ref_date = qtr_start
  start_date = data_start
  idx_fn = "kr_idx"
  update_kidx(ref_date,sheet_num,idx_fn,data_start)

  #update quarterly idx
  sheet_num = 'kidx-W'
  ref_date = week_start
  start_date = data_start
  idx_fn = "kr_idx"
  sector_rank<-update_kidx(ref_date,sheet_num,idx_fn,data_start)

  #reorder kr_idx based on sector_rank calculation
  reorder_gs_sheet('kr_idx',sector_rank)
  print("set up new kr_idx")

  #update reversal idx
  sheet_num = 'kidx-exe'
  ref_date = reversal_start
  start_date = data_start
  idx_fn = "kr_idx"
  exe_rank<-update_kidx(ref_date,sheet_num,idx_fn,data_start)

    #update auto parts weekly
  sheet_num = 'sub_sector'
  start_date <- data_start
  ref_date = week_start
  idx_fn = "kr_idx"
  update_ksep(ref_date,sheet_num,idx_fn,data_start,sector_rank)



   #reorder kr_idx_exe based on sector_rank calculation
  reorder_gs_sheet('kr_idx_exe',exe_rank)



  #update zg quarterly idx
  sheet_num = 'zg_idx'
  start_date <- data_start
  ref_date = week_start
  idx_fn = "zg_sub_idx"
  sector_rank<-update_kidx(ref_date,sheet_num,idx_fn,data_start)
  reorder_gs_sheet('zg_sub_idx',sector_rank)

  #update zg sep chart quarter
  sheet_num = 'zg_sep_w'
  start_date <- data_start
  ref_date = week_start
  idx_fn = "zg_sub_idx"
  update_ksep(ref_date,sheet_num,idx_fn,data_start,sector_rank)

  #update semi quarterly idx
  sheet_num = 'semi_idx'
  start_date <- data_start
  ref_date = week_start
  idx_fn = "semi_sub_idx"
  sector_rank<-update_kidx(ref_date,sheet_num,idx_fn,data_start)
  reorder_gs_sheet('semi_sub_idx',sector_rank)

  #update semi sep weekly
  sheet_num = 'semi_sep_w'
  start_date <- data_start
  ref_date = week_start
  idx_fn = "semi_sub_idx"
  update_ksep(ref_date,sheet_num,idx_fn,data_start,sector_rank)


}

#uidx 5days snapshot
#modifying now 250223
update_uidxw <- function(ref_date,sheet_num,idx_fn,ref_rng){
  #envrionment for data


  idx_gs_lst <- read_gs_idx(idx_fn)
  weight_lst<-idx_gs_lst[[2]]

  smb_lst<-idx_gs_lst[[1]]

  db_xts<-lapply(smb_lst,function(x) getSymbols(x[!(x %in% ls(envir=tickerData))],src='yahoo',env=tickerData,from=ref_date))

  ref_prices=lapply(smb_lst,function(x) do.call(cbind,lapply(x,function(x) coredata(Ad(get(x,envir=tickerData)[ref_date])))))
  ref_pf = mapply(function(X,Y){X/Y}, X=weight_lst,Y=ref_prices)

  print('calculate portfolio factor')
  prices_run=lapply(smb_lst, function(x) do.call(cbind,lapply(x,function(x){ print(x);coredata(Ad(get(x,envir = tickerData))[paste0(ref_date,'::')])})))
  print("competed xts")
  #prices_run_idx = mapply(function(X,Y){ print(dim(X)); X %*% as.numeric(Y)},X=prices_run,Y=ref_pf,SIMPLIFY = FALSE)
  prices_run_idx = mapply(function(X,Y){ print(dim(X)); X %*% as.numeric(Y)},X=prices_run,Y=ref_pf)
  prices_run_idx = prices_run_idx[1:6,]

  #modifying here
  prices_run_idx_sort<-prices_run_idx[,order(tail(prices_run_idx,n=1),decreasing = T)]

  sector_rank <- order(tail(prices_run_idx,n=1),decreasing = T)
  print(tail(prices_run_idx,n=1))

  print("sector rank")
  print(sector_rank)

  print('matrix X vector ')
  prices_run.xts <-xts(prices_run_idx_sort,index(get(smb_lst[[1]][1],envir=tickerData)[paste0(ref_date,'::')])[1:6])[,1:8]
  #colnames(prices_run.xts)<-names(smb_lst)
  prices_run.df<-data.frame(date=index(prices_run.xts),coredata(prices_run.xts))

  gs4_auth(email = "coatle0@gmail.com")
  ssid <- "1Edz1EPV6hqBM2tMKSkA3zNmysmugMrAg1u2H3fheXaM"
  #range_clear(ssid,sheet=sheet_num)
  range_write(ssid,prices_run.df,range=ref_rng,col_names = TRUE,sheet=sheet_num)

  return(sector_rank)
}



#function for udpate sheets
#modifying now 230518
update_uidx <- function(ref_date,sheet_num,idx_fn){
  #envrionment for data


  idx_gs_lst <- read_gs_idx(idx_fn)
  weight_lst<-idx_gs_lst[[2]]

  smb_lst<-idx_gs_lst[[1]]

  db_xts<-lapply(smb_lst,function(x) getSymbols(x[!(x %in% ls(envir=tickerData))],src='yahoo',env=tickerData,from=ref_date))

  ref_prices=lapply(smb_lst,function(x) do.call(cbind,lapply(x,function(x) coredata(Ad(get(x,envir=tickerData)[ref_date])))))
  ref_pf = mapply(function(X,Y){X/Y}, X=weight_lst,Y=ref_prices)

  print('calculate portfolio factor')
  prices_run=lapply(smb_lst, function(x) do.call(cbind,lapply(x,function(x){ print(x);coredata(Ad(get(x,envir = tickerData)))})))
  print("competed xts")
  #prices_run_idx = mapply(function(X,Y){ print(dim(X)); X %*% as.numeric(Y)},X=prices_run,Y=ref_pf,SIMPLIFY = FALSE)
  prices_run_idx = mapply(function(X,Y){ print(dim(X)); X %*% as.numeric(Y)},X=prices_run,Y=ref_pf)

  #modifying here
  prices_run_idx_sort<-prices_run_idx[,order(colSums(tail(prices_run_idx,n=1)),decreasing = T)]

  sector_rank <- order(tail(prices_run_idx,n=1),decreasing = T)
  print(tail(prices_run_idx,n=1))

  print("sector rank")
  print(sector_rank)

  print('matrix X vector ')
  prices_run.xts <-xts(prices_run_idx_sort,index(get(smb_lst[[1]][1],envir=tickerData)))[paste0(ref_date,'::')]
  #colnames(prices_run.xts)<-names(smb_lst)
  prices_run.df<-data.frame(date=index(prices_run.xts),coredata(prices_run.xts))

  gs4_auth(email = "coatle0@gmail.com")
  ssid <- "1Edz1EPV6hqBM2tMKSkA3zNmysmugMrAg1u2H3fheXaM"
  range_clear(ssid,sheet=sheet_num)
  range_write(ssid,prices_run.df,range="A1",col_names = TRUE,sheet=sheet_num)

  return(sector_rank)
}



update_usep <- function(ref_date,sheet_num,idx_fn,sector_rank){
  #envrionment for data
  tickerData <- new.env()


  idx_gs_lst <- read_gs_idx(idx_fn)
  weight_lst<-idx_gs_lst[[2]]

  smb_lst<-idx_gs_lst[[1]]

  #adopt sector ranking
  weight_lst <- weight_lst[sector_rank]
  smb_lst <- smb_lst[sector_rank]
  nsmb_top5 <- sum(sapply(smb_lst[1:5],length))

  db_xts<-lapply(smb_lst,function(x) getSymbols(x[!(x %in% ls(envir=tickerData))],src='yahoo',env=tickerData,from=ref_date))

  ref_prices=lapply(smb_lst,function(x) do.call(cbind,lapply(x,function(x) coredata(Ad(get(x,envir=tickerData)[ref_date])))))

  ref_pf = mapply(function(X,Y){X/Y}, X=weight_lst,Y=ref_prices)

  print('calculate portfolio factor')
  prices_run=lapply(smb_lst, function(x) do.call(cbind,lapply(x,function(x){ print(x);coredata(Ad(get(x,envir = tickerData)))})))
  print("competed xts")
  prices_run_idx = mapply(function(X,Y,Z){ as.data.frame(sweep(X,2,Y,FUN="/")*100) %>% set_names(Z)},X=prices_run,Y=ref_prices,Z=smb_lst)
  print('matrix X vector ')
  prices_run_idx_sort <-lapply(prices_run_idx, function(x) x[,order(colSums(tail(x,n=1)),decreasing=T)[1:3]])
  prices_run.xts <-lapply(prices_run_idx_sort,function(x){xts(x,index(get(smb_lst[[1]][1],envir=tickerData)))[paste0(ref_date,'::')]})
  names(prices_run.xts)<- c()

  prices_run.df<-do.call(merge,prices_run.xts)

  #prices_run.top8 <-prices_run.df[,order(colSums(tail(prices_run.df)),decreasing = T)[1:8]]

  prices_run.df1<-data.frame(date=index(prices_run.df),coredata(prices_run.df[,1:15]))
  prices_run.df2<-data.frame(date=index(prices_run.df),coredata(prices_run.df[,16:dim(prices_run.df)[2]]))




  gs4_auth(email = "coatle0@gmail.com")
  ssid <- "1Edz1EPV6hqBM2tMKSkA3zNmysmugMrAg1u2H3fheXaM"
  range_clear(ssid,sheet=sheet_num)
  range_write(ssid,prices_run.df1,range="A1",col_names = TRUE,sheet=sheet_num)


  gs4_auth(email = "coatle0@gmail.com")
  ssid <- "1Edz1EPV6hqBM2tMKSkA3zNmysmugMrAg1u2H3fheXaM"
  range_clear(ssid,sheet='Uindex_sep2')
  range_write(ssid,prices_run.df2,range="A1",col_names = TRUE,sheet='Uindex_sep2')
}


update_myuidx<-function(qtr_ref_date,week_ref_date,idx_fn){

  #quarterly update
  sector_rank<-update_uidx(qtr_ref_date,"Uindex-Q",idx_fn)
  sector_rank<-update_uidx(week_ref_date,"Uindex-W",idx_fn)
  update_usep(week_ref_date,"Uindex_sep1",idx_fn,sector_rank)
  reorder_gs_sheet('us_idx',sector_rank)
}

init_volmon_ori<-function(wd){
  vmonenv <- new.env()
  diff_env <- new.env()
  nor_vol_env <- new.env()
  
  wd_str<-paste0("C:/",wd,"/")
  
  assign("wd_str",wd_str,envir=.GlobalEnv)
  
  today_str <- Sys.Date()
  assign('today_str',today_str,envir=.GlobalEnv)
  
  code<-code_get()
  assign('code',code,envir=.GlobalEnv)
  
  time_index <- as.POSIXct(character())
  empty_xts <- xts(matrix(ncol = 5, nrow = 0), order.by = time_index)
  
  # 컬럼 이름 지정
  colnames(empty_xts) <- c('open','high','low','close','volume')
  
  
  volmon <- read_csv('c:/lab/s101_v2.csv',locale=locale('ko',encoding='cp949'))
  
  jm_lst<-substr(volmon$jm,2,7)
  assign('jm_lst',jm_lst,envir=.GlobalEnv)
  
  idx_gs_lst <- read_gs_idx('kr_idx')
  kweight_lst<-idx_gs_lst[[2]]
  ksmb_lst<-idx_gs_lst[[1]]
  assign('ksmb_lst',ksmb_lst,envir=.GlobalEnv)
  assign('kweight_lst',kweight_lst,envir=.GlobalEnv)
  
  
  
  jmnm_lst<-lapply(jm_lst,function(x) code$name[match(x,code$scode)])
  jmnm_lst <- unlist(jmnm_lst)
  assign('jmnm_lst',jmnm_lst,envir=.GlobalEnv)
  
  init_envir<-lapply(jmnm_lst,function(x) assign(x,empty_xts,envir=vmonenv))

  #load vsd file
  # vsdfm_lst<-lapply(ksmb_lst,function(x){
  #   dut<-read.csv(paste0(wd_str,'/tm_study/',x,'_vsdfm.csv'));
  #   dt<-paste0(today_str,' ',dut$idx)
  #   dt<-as.POSIXct(dt,format="%Y-%m-%d %H:%M");
  #   #print(y)
  #   dut_x <- xts(dut[,c('mean','sd3')],dt);
  #   assign(paste0(code[match(substr(x,2,7),code$code),2]$name,"_vsdfm"),dut_x,envir=vmonenv)
  # }
  
  assign('vmonenv',vmonenv,envir=.GlobalEnv)
  assign('diff_env',diff_env,envir=.GlobalEnv)
  assign('nor_vol_env',nor_vol_env,envir=.GlobalEnv)

  #initialize tgt_name_sort and assign as global variable
  tgt_name_sort <- data.frame()
  assign('tgt_name_sort',tgt_name_sort,envir=.GlobalEnv)


  save.image(file=paste0(wd_str,"vmonGlobal.RData"))
  #saveRDS(vmonenv,file=paste0(wd_str,"vmonenv.RData"))
  #saveRDS(diff_env,file=paste0(wd_str,"diff_env.RData"))
  #saveRDS(nor_vol_env,file=paste0(wd_str,"nor_vol_env.RData"))
  
}


init_volmon<-function(wd){
  vmonenv <- new.env()
  diff_env <- new.env()
  nor_vol_env <- new.env()
  
  wd_str<-paste0("C:/",wd,"/")
  
  assign("wd_str",wd_str,envir=.GlobalEnv)
  
  today_str <- Sys.Date()
  assign('today_str',today_str,envir=.GlobalEnv)
  
  code<-code_get()
  assign('code',code,envir=.GlobalEnv)
  
  time_index <- as.POSIXct(character())
  empty_xts <- xts(matrix(ncol = 5, nrow = 0), order.by = time_index)
  
  # 컬럼 이름 지정
  colnames(empty_xts) <- c('open','high','low','close','volume')
  
  
  volmon <- read_csv('c:/lab/s101_v2.csv',locale=locale('ko',encoding='cp949'))
  
  jm_lst<-substr(volmon$jm,2,7)
  assign('jm_lst',jm_lst,envir=.GlobalEnv)
  
  idx_gs_lst <- read_gs_idx('kr_idx_exe')
  kweight_lst<-idx_gs_lst[[2]]
  ksmb_lst<-idx_gs_lst[[1]]
  assign('ksmb_lst',ksmb_lst,envir=.GlobalEnv)
  assign('kweight_lst',kweight_lst,envir=.GlobalEnv)
  
  
  
  jmnm_lst<-lapply(jm_lst,function(x) code$name[match(x,code$scode)])
  jmnm_lst <- unlist(jmnm_lst)
  assign('jmnm_lst',jmnm_lst,envir=.GlobalEnv)
  
  init_envir<-lapply(jmnm_lst,function(x) assign(x,empty_xts,envir=vmonenv))

  #load vsd file
  # vsdfm_lst<-lapply(ksmb_lst,function(x){
  #   dut<-read.csv(paste0(wd_str,'/tm_study/',x,'_vsdfm.csv'));
  #   dt<-paste0(today_str,' ',dut$idx)
  #   dt<-as.POSIXct(dt,format="%Y-%m-%d %H:%M");
  #   #print(y)
  #   dut_x <- xts(dut[,c('mean','sd3')],dt);
  #   assign(paste0(code[match(substr(x,2,7),code$code),2]$name,"_vsdfm"),dut_x,envir=vmonenv)
  # }
  
  assign('vmonenv',vmonenv,envir=.GlobalEnv)
  assign('diff_env',diff_env,envir=.GlobalEnv)
  assign('nor_vol_env',nor_vol_env,envir=.GlobalEnv)

  #initialize tgt_name_sort and assign as global variable
  tgt_name_sort <- data.frame()
  assign('tgt_name_sort',tgt_name_sort,envir=.GlobalEnv)


  save.image(file=paste0(wd_str,"vmonGlobal.RData"))
  #saveRDS(vmonenv,file=paste0(wd_str,"vmonenv.RData"))
  #saveRDS(diff_env,file=paste0(wd_str,"diff_env.RData"))
  #saveRDS(nor_vol_env,file=paste0(wd_str,"nor_vol_env.RData"))
  
}


init_volmon2<-function(wd){
  print("init_volmon2")
  vmonenv <- new.env()
  diff_env <- new.env()
  nor_vol_env <- new.env()
  
  wd_str<-paste0("C:/",wd,"/")
  
  assign("wd_str",wd_str,envir=.GlobalEnv)
  
  today_str <- Sys.Date()
  assign('today_str',today_str,envir=.GlobalEnv)
  
  code<-code_get()
  assign('code',code,envir=.GlobalEnv)
  
  time_index <- as.POSIXct(character())
  empty_xts <- xts(matrix(ncol = 5, nrow = 0), order.by = time_index)
  
  # 컬럼 이름 지정
  colnames(empty_xts) <- c('open','high','low','close','volume')
  
  
  volmon <- read_csv('c:/lab/s110_comprehensive_core.csv',locale=locale('ko',encoding='cp949'))
  
  jm_lst<-substr(volmon$jm,2,7)
  assign('jm_lst',jm_lst,envir=.GlobalEnv)
  
  idx_gs_lst <- read_gs_idx('kr_idx_exe2')
  kweight_lst<-idx_gs_lst[[2]]
  ksmb_lst<-idx_gs_lst[[1]]
  assign('ksmb_lst',ksmb_lst,envir=.GlobalEnv)
  assign('kweight_lst',kweight_lst,envir=.GlobalEnv)
  
  
  
  jmnm_lst<-lapply(jm_lst,function(x) code$name[match(x,code$scode)])
  jmnm_lst <- unlist(jmnm_lst)
  assign('jmnm_lst',jmnm_lst,envir=.GlobalEnv)
  
  init_envir<-lapply(jmnm_lst,function(x) assign(x,empty_xts,envir=vmonenv))

  #load vsd file
  # vsdfm_lst<-lapply(ksmb_lst,function(x){
  #   dut<-read.csv(paste0(wd_str,'/tm_study/',x,'_vsdfm.csv'));
  #   dt<-paste0(today_str,' ',dut$idx)
  #   dt<-as.POSIXct(dt,format="%Y-%m-%d %H:%M");
  #   #print(y)
  #   dut_x <- xts(dut[,c('mean','sd3')],dt);
  #   assign(paste0(code[match(substr(x,2,7),code$code),2]$name,"_vsdfm"),dut_x,envir=vmonenv)
  # }
  
  assign('vmonenv',vmonenv,envir=.GlobalEnv)
  assign('diff_env',diff_env,envir=.GlobalEnv)
  assign('nor_vol_env',nor_vol_env,envir=.GlobalEnv)

  #initialize tgt_name_sort and assign as global variable
  tgt_name_sort <- data.frame()
  assign('tgt_name_sort',tgt_name_sort,envir=.GlobalEnv)


  save.image(file=paste0(wd_str,"vmonGlobal2.RData"))
  #saveRDS(vmonenv,file=paste0(wd_str,"vmonenv.RData"))
  #saveRDS(diff_env,file=paste0(wd_str,"diff_env.RData"))
  #saveRDS(nor_vol_env,file=paste0(wd_str,"nor_vol_env.RData"))
  
}

resume_env<-function(wd){
  wd_str<-paste0("C:/",wd,"/")
  load(paste0(wd_str,"vmonGlobal.RData"),envir=.GlobalEnv)
  #vmonenv<-readRDS("vmonenv.RData")
  #diff_env<-readRDS("diff_env.RData")
  #nor_vol_env<-readRDS("nor_vol_env.RData")

  #assign('vmonenv',vmonenv,envir=.GlobalEnv)
  #assign('diff_env',diff_env,envir=.GlobalEnv)
  #assign('nor_vol_env',nor_vol_env,envir=.GlobalEnv)
}

resume_env2<-function(wd){
  wd_str<-paste0("C:/",wd,"/")
  load(paste0(wd_str,"vmonGlobal2.RData"),envir=.GlobalEnv)
  #vmonenv<-readRDS("vmonenv.RData")
  #diff_env<-readRDS("diff_env.RData")
  #nor_vol_env<-readRDS("nor_vol_env.RData")

  #assign('vmonenv',vmonenv,envir=.GlobalEnv)
  #assign('diff_env',diff_env,envir=.GlobalEnv)
  #assign('nor_vol_env',nor_vol_env,envir=.GlobalEnv)
}

update_volmon<-function(wd){

wd_str<-paste0("C:/",wd,"/")
resume_env(wd)  
load(paste0(wd_str,"vmonGlobal.RData"))

volmon<-read_csv(paste0(wd_str,"volmon_s101_v2.csv"),locale=locale('ko',encoding='cp949'))
jm_lst<-t(volmon[,2])
time_unq <- format(Sys.time(), "%H%M")
print(time_unq)
#time_stamp <- paste0(substr(time_unq,1,3),ifelse(as.numeric(substr(time_unq,4,4))>5,'5','0'))
time_stamp <- time_unq
#print(time_stamp)
#data frame to list
volmon_lst<-split(volmon,row(volmon)[,2])

#input volmon
volmon_xts_lst<-lapply(as.list(time_stamp),function(x) { mapply(function(X,Y){dt<-paste0(today_str,' ',Y);
dt<-as.POSIXct(dt,format="%Y-%m-%d %H%M");
x_xts<-xts(X[,c('open','high','low','close','volume')],dt);
tgt_dut<-get(X$code_name,envir=vmonenv);
if (!is.null(tgt_dut) && nrow(tgt_dut) > 0) {
  tgt_dut <- tgt_dut[index(tgt_dut) != index(x_xts), , drop = FALSE]
}
x_xts_up <- rbind(tgt_dut, x_xts)
assign(X$code_name,x_xts_up,envir=vmonenv)
temp<-Y
},X=volmon_lst,Y=x);
}
)
assign('vmonenv',vmonenv,envir=.GlobalEnv)
print('volmon update completed')

save.image(file=paste0(wd_str,"vmonGlobal.RData"))

}


update_volmon2<-function(wd){
print(" running update_volmon2")
wd_str<-paste0("C:/",wd,"/")
resume_env2(wd)  
load(paste0(wd_str,"vmonGlobal2.RData"))

volmon<-read_csv(paste0(wd_str,"volmon_s110_comprehensive_core.csv"),locale=locale('ko',encoding='cp949'))
jm_lst<-t(volmon[,2])
time_lst <- volmon$time
time_lst <- substr(time_lst,1,4)
time_unq <- unique(time_lst)[1]
print(time_unq)
#time_stamp <- paste0(substr(time_unq,1,3),ifelse(as.numeric(substr(time_unq,4,4))>5,'5','0'))
time_stamp <- time_unq
#print(time_stamp)
#data frame to list
volmon_lst<-split(volmon,row(volmon)[,2])

#input volmon
volmon_xts_lst<-lapply(as.list(time_stamp),function(x) { mapply(function(X,Y){dt<-paste0(today_str,' ',Y);
dt<-as.POSIXct(dt,format="%Y-%m-%d %H%M");
x_xts<-xts(X[,c('open','high','low','close','volume')],dt);
tgt_dut<-get(X$code_name,envir=vmonenv);
x_xts_up<-rbind(tgt_dut,x_xts);
assign(X$code_name,x_xts_up,envir=vmonenv)
temp<-Y
},X=volmon_lst,Y=x);
}
)
assign('vmonenv',vmonenv,envir=.GlobalEnv)
print('volmon update completed')

save.image(file=paste0(wd_str,"vmonGlobal2.RData"))

}


cal_5m_idx<- function(){
  ref_prices=lapply(ksmb_lst,function(x) do.call(cbind,lapply(
    x,function(x) coredata(Cl(get(x,envir=vmonenv)[1]))))%>%`colnames<-`(x))
  
  prices_run_ft<-lapply(ksmb_lst,function(x){do.call(merge,lapply(x,
                                                                  function(y){Cl(get(y,envir=vmonenv))}))}%>%`colnames<-`(x))
  
  ref_pf = mapply(function(X,Y){X/Y}, X=kweight_lst,Y=ref_prices,SIMPLIFY = FALSE)
  
  
  prices_run.idx = mapply(function(X,Y){X %*% as.numeric(Y)},X=prices_run_ft,
                          Y=ref_pf,SIMPLIFY = FALSE)
  
  prices_run.xts = mapply(function(X,Y){ xts(X,index(Y))},X=prices_run.idx,
                          Y=prices_run_ft,SIMPLIFY = FALSE)
  idx_sort <- order(sapply(prices_run.xts,function(x) sum(tail(x[,1]))),decreasing=TRUE)
  
  prices_run_sort.xts<-prices_run.xts[idx_sort]
  ksmb_lst_sort<-ksmb_lst[idx_sort]
  assign('ksmb_lst_sort',ksmb_lst_sort,envir=.GlobalEnv)
  
  idx_all.xts <- do.call(merge, prices_run_sort.xts)
  idx_all.xts <- idx_all.xts[complete.cases(coredata(idx_all.xts)), ]
  tstamp <- strsplit(as.character(index(idx_all.xts)), " ")
  second_tokens <- sapply(tstamp, function(x) x[2])

  idx_all.df <- data.frame(time=second_tokens,coredata(idx_all.xts))
  idx_all.df <- idx_all.df[!duplicated(second_tokens, fromLast = TRUE), , drop = FALSE]
  write_rtgs_sheet(idx_all.df,'fm_rt','A1')
  #process sep chart

  ref_prices=lapply(ksmb_lst_sort[1:9],function(x) do.call(cbind,lapply(x,function(x) coredata(Cl(get(x,envir=vmonenv)))[1])))
  prices_run=lapply(ksmb_lst_sort[1:9], function(x) do.call(cbind,lapply(x,function(x) coredata(Cl(get(x,envir = vmonenv))))))
  prices_run_normal = mapply(function(X,Y,Z){as.data.frame(sweep(X,2,Y,FUN="/")*100) %>% set_names(Z)},X=prices_run,Y=ref_prices,Z=ksmb_lst_sort[1:9])
  prices_run_idx_sort <-lapply(prices_run_normal, function(x) x[,order(colSums(tail(x,n=1)),decreasing=T)[1:3]])
  
  prices_run_idx_sort_df<-as.data.frame(prices_run_idx_sort)
  tgt_colnames <- strsplit(colnames(prices_run_idx_sort_df), split = "\\.")
  tgt_colnames <-lapply(tgt_colnames, function(x) return(x[2]))
  colnames(prices_run_idx_sort_df) <-   tgt_colnames
  idx_all.xts <- do.call(merge,prices_run_sort.xts)
  
  tstamp <- strsplit(as.character(index(get(ksmb_lst[[1]][1],envir=vmonenv))), " ")
  second_tokens <- sapply(tstamp, function(x) x[2])

  prices_run.df<-data.frame(time=second_tokens,prices_run_idx_sort_df)
  prices_run.df <- prices_run.df[!duplicated(second_tokens, fromLast = TRUE), , drop = FALSE]
  write_rtgs_sheet(prices_run.df,'fm_rt_sep','A1')

  #assign tgt_name dataframe
  tgt_name_sort_update<-data.frame(time=tail(prices_run.df$time,n=1),t(colnames(prices_run.df)[2:dim(prices_run.df)[2]]))
  tgt_name_sort <- rbind(tgt_name_sort,tgt_name_sort_update)
  write_rtgs_sheet(tgt_name_sort,'fm_rt_name','A1')

  write.csv(tgt_name_sort, file = paste0('rt_name',today_str,".csv"),row.names=FALSE)


  assign('tgt_name_sort',tgt_name_sort,envir=.GlobalEnv)
  save.image(file=paste0(wd_str,"vmonGlobal.RData"))


}

cal_5m_idx_rest<- function(){
  ref_prices=lapply(ksmb_lst,function(x) do.call(cbind,lapply(
    x,function(x) coredata(Cl(get(x,envir=vmonenv)[1]))))%>%`colnames<-`(x))
  
  prices_run_ft<-lapply(ksmb_lst,function(x){do.call(merge,lapply(x,
                                                                  function(y){Cl(get(y,envir=vmonenv))}))}%>%`colnames<-`(x))
  
  ref_pf = mapply(function(X,Y){X/Y}, X=kweight_lst,Y=ref_prices,SIMPLIFY = FALSE)
  
  
  prices_run.idx = mapply(function(X,Y){X %*% as.numeric(Y)},X=prices_run_ft,
                          Y=ref_pf,SIMPLIFY = FALSE)
  
  prices_run.xts = mapply(function(X,Y){ xts(X,index(Y))},X=prices_run.idx,
                          Y=prices_run_ft,SIMPLIFY = FALSE)
  idx_sort <- order(sapply(prices_run.xts,function(x) sum(tail(x[,1]))),decreasing=TRUE)
  
  prices_run_sort.xts<-prices_run.xts[idx_sort]
  ksmb_lst_sort<-ksmb_lst[idx_sort]
  assign('ksmb_lst_sort',ksmb_lst_sort,envir=.GlobalEnv)

  idx_all.xts <- do.call(merge,prices_run_sort.xts)
  tstamp <- strsplit(as.character(index(idx_all.xts)), " ")
  second_tokens <- sapply(tstamp, function(x) x[2])

  idx_all.df <- data.frame(time=second_tokens,coredata(idx_all.xts))
  #write_rtgs_sheet(idx_all.df,'fm_rt_101','A1')
  #process sep chart

  ref_prices=lapply(ksmb_lst_sort[1:9],function(x) do.call(cbind,lapply(x,function(x) coredata(Cl(get(x,envir=vmonenv)))[1])))
  prices_run=lapply(ksmb_lst_sort[1:9], function(x) do.call(cbind,lapply(x,function(x) coredata(Cl(get(x,envir = vmonenv))))))
  prices_run_normal = mapply(function(X,Y,Z){as.data.frame(sweep(X,2,Y,FUN="/")*100) %>% set_names(Z)},X=prices_run,Y=ref_prices,Z=ksmb_lst_sort[1:9])
  prices_run_idx_sort <-lapply(prices_run_normal, function(x) x[,order(colSums(tail(x,n=1)),decreasing=T)[1:3]])
  
  prices_run_idx_sort_df<-as.data.frame(prices_run_idx_sort)
  tgt_colnames <- strsplit(colnames(prices_run_idx_sort_df), split = "\\.")
  tgt_colnames <-lapply(tgt_colnames, function(x) return(x[2]))
  colnames(prices_run_idx_sort_df) <-   tgt_colnames
  idx_all.xts <- do.call(merge,prices_run_sort.xts)
  
  tstamp <- strsplit(as.character(index(get(ksmb_lst[[1]][1],envir=vmonenv))), " ")
  second_tokens <- sapply(tstamp, function(x) x[2])

  prices_run.df<-data.frame(time=second_tokens,prices_run_idx_sort_df)
  #write_rtgs_sheet(prices_run.df,'fm_rt_sep_s101','A1')

  #assign tgt_name dataframe
  tgt_name_sort_update<-data.frame(time=tail(prices_run.df$time,n=1),t(colnames(prices_run.df)[2:dim(prices_run.df)[2]]))
  tgt_name_sort <- rbind(tgt_name_sort,tgt_name_sort_update)
  #write_rtgs_sheet(tgt_name_sort,'fm_rt_name_101','A1')

  #write.csv(tgt_name_sort, file = paste0('rt_name_s101',today_str,".csv"),row.names=FALSE)


  assign('tgt_name_sort',tgt_name_sort,envir=.GlobalEnv)
  save.image(file=paste0(wd_str,"vmonGlobal.RData"))

  return(tgt_name_sort)

}


cal_5m_idx_rest2<- function(){
  ref_prices=lapply(ksmb_lst,function(x) do.call(cbind,lapply(
    x,function(x) coredata(Cl(get(x,envir=vmonenv)[1]))))%>%`colnames<-`(x))
  
  prices_run_ft<-lapply(ksmb_lst,function(x){do.call(merge,lapply(x,
                                                                  function(y){Cl(get(y,envir=vmonenv))}))}%>%`colnames<-`(x))
  
  ref_pf = mapply(function(X,Y){X/Y}, X=kweight_lst,Y=ref_prices,SIMPLIFY = FALSE)
  
  
  prices_run.idx = mapply(function(X,Y){X %*% as.numeric(Y)},X=prices_run_ft,
                          Y=ref_pf,SIMPLIFY = FALSE)
  
  prices_run.xts = mapply(function(X,Y){ xts(X,index(Y))},X=prices_run.idx,
                          Y=prices_run_ft,SIMPLIFY = FALSE)
  idx_sort <- order(sapply(prices_run.xts,function(x) sum(tail(x[,1]))),decreasing=TRUE)
  
  prices_run_sort.xts<-prices_run.xts[idx_sort]
  ksmb_lst_sort<-ksmb_lst[idx_sort]
  assign('ksmb_lst_sort',ksmb_lst_sort,envir=.GlobalEnv)

  idx_all.xts <- do.call(merge,prices_run_sort.xts)
  tstamp <- strsplit(as.character(index(idx_all.xts)), " ")
  second_tokens <- sapply(tstamp, function(x) x[2])

  idx_all.df <- data.frame(time=second_tokens,coredata(idx_all.xts))
  #write_rtgs_sheet(idx_all.df,'fm_rt_s110','A1')
  #process sep chart

  ref_prices=lapply(ksmb_lst_sort[1:9],function(x) do.call(cbind,lapply(x,function(x) coredata(Cl(get(x,envir=vmonenv)))[1])))
  prices_run=lapply(ksmb_lst_sort[1:9], function(x) do.call(cbind,lapply(x,function(x) coredata(Cl(get(x,envir = vmonenv))))))
  prices_run_normal = mapply(function(X,Y,Z){as.data.frame(sweep(X,2,Y,FUN="/")*100) %>% set_names(Z)},X=prices_run,Y=ref_prices,Z=ksmb_lst_sort[1:9])
  prices_run_idx_sort <-lapply(prices_run_normal, function(x) x[,order(colSums(tail(x,n=1)),decreasing=T)[1:3]])
  
  prices_run_idx_sort_df<-as.data.frame(prices_run_idx_sort)
  tgt_colnames <- strsplit(colnames(prices_run_idx_sort_df), split = "\\.")
  tgt_colnames <-lapply(tgt_colnames, function(x) return(x[2]))
  colnames(prices_run_idx_sort_df) <-   tgt_colnames
  idx_all.xts <- do.call(merge,prices_run_sort.xts)
  
  tstamp <- strsplit(as.character(index(get(ksmb_lst[[1]][1],envir=vmonenv))), " ")
  second_tokens <- sapply(tstamp, function(x) x[2])

  prices_run.df<-data.frame(time=second_tokens,prices_run_idx_sort_df)
  #write_rtgs_sheet(prices_run.df,'fm_rt_sep_s110','A1')

  #assign tgt_name dataframe
  tgt_name_sort_update<-data.frame(time=tail(prices_run.df$time,n=1),t(colnames(prices_run.df)[2:dim(prices_run.df)[2]]))
  tgt_name_sort <- rbind(tgt_name_sort,tgt_name_sort_update)
  #write_rtgs_sheet(tgt_name_sort,'fm_rt_name_s110','A1')

  #write.csv(tgt_name_sort, file = paste0('rt_name_S110',today_str,".csv"),row.names=FALSE)


  assign('tgt_name_sort',tgt_name_sort,envir=.GlobalEnv)
  save.image(file=paste0(wd_str,"vmonGlobal2.RData"))

  return(tgt_name_sort)

}



volmon_vol_diff <- function(){lapply(volmon$code_name,function(x){
  dut<-get(x,envir=vmonenv)

  vol_diff <- diff(dut$volume)
  vol_diff$volume[1]<-dut$volume[1]
  dut$volume <- vol_diff
  dut_vsd <- get(paste0(x,"_vsdfm"),envir=vmonenv)
  #5min ohlc
  dut10<-to.minutes5(dut)
  #align to 5min
  dut10a<-align.time(dut10,60*5)
  assign(x,dut10a,envir=diff_env)
  dut10a_nor <- (dut10a$dut.Volume-dut_vsd$mean[index(dut10a)])/dut_vsd$sd3[index(dut10a)]
  colnames(dut10a_nor)[1]<- paste0(x,'nvol')
  assign(x,dut10a_nor,envir=nor_vol_env)
  return(dut10a_nor)
}
) %>% `names<-`(volmon$code_name)
}

prices_idx_cal<- function(){
  ref_prices=lapply(ksmb_lst,function(x) do.call(cbind,lapply(
    x,function(x) coredata(Op(get(x,envir=vmonenv)[1]))))%>%`colnames<-`(x))

  prices_run_ft<-lapply(ksmb_lst,function(x){do.call(merge,lapply(x,
                                                                  function(y){Cl(get(y,envir=diff_env))}))}%>%`colnames<-`(x))

  ref_pf = mapply(function(X,Y){X/Y}, X=kweight_lst,Y=ref_prices,SIMPLIFY = FALSE)


  prices_run.idx = mapply(function(X,Y){X %*% as.numeric(Y)},X=prices_run_ft,
                          Y=ref_pf,SIMPLIFY = FALSE)

  prices_run.xts = mapply(function(X,Y){ xts(X,index(Y))},X=prices_run.idx,
                          Y=prices_run_ft,SIMPLIFY = FALSE)
}

vol_nor_idx_cal<-function(){
  vol_run_ft<-lapply(ksmb_lst,function(x){temp<-rowSums(do.call(merge,lapply(x,
                                                                             function(y){(get(y,envir=nor_vol_env))})))/length(x);
  xts(temp,index(get(ksmb_lst[[1]][1],envir=nor_vol_env)))

  }
  )
}


volmon_idx_sep <- function(){
  ref_prices=lapply(jm_lst,function(x) coredata(Op(get(x,envir=vmonenv)[2]))%>%`colnames<-`(x))
  prices_run_ft<-lapply(jm_lst,function(x) Cl(get(x,envir=diff_env)) %>%`colnames<-`(paste0(x,'_idx')))

  prices_run.nor = mapply(function(X,Y,Z){as.data.frame(sweep(X,2,Y,FUN='/')*100)%>% set_names(Z)},X=prices_run_ft,Y=ref_prices,Z=jm_lst)

  prices_run.nor = mapply(function(X,Y){print(colnames(X)); temp<-(coredata(X)/as.numeric(Y))*100;xts(temp,index(prices_run_ft[[1]]))},
                          X=prices_run_ft,Y=ref_prices,SIMPLIFY = FALSE)



  vol_nor_lst <-lapply(jm_lst,function(x) get(x,envir=nor_vol_env) %>%`colnames<-`(paste0(x,'_nvol')))

  sep_idx_nvol_lst <- mapply(function(X,Y,Z){ merge(X,Y) %>% `colnames<-`(c(paste0(Z,'_idx'),paste0(Z,'_nvol'))) },X=prices_run.nor,Y=vol_nor_lst,Z=jm_lst,SIMPLIFY = FALSE)

  names(sep_idx_nvol_lst) <- jm_lst


  #sep_idx_nvol_lst<-sep_idx_nvol_lst[order(sapply(sep_idx_nvol_lst,function(x){chk_strong<-sum(x[,1]);print(chk_strong);return(chk_strong)}),decreasing=TRUE)]
  sep_ind_nvol_lst_mer <- do.call(merge,sep_idx_nvol_lst)

  sep_idx_nvol_df <- coredata(sep_ind_nvol_lst_mer)

  #special jm name to compensate
  #special_jm <- c('JYP','PLUS','KG')
  pfsmb_ary<-unlist(pfsmb_lst)
  #pfsmb_ary<-c(pfsmb_ary,special_jm)
  pf_pattern<-paste(pfsmb_ary,collapse = '|')
  pf_df<-sep_idx_nvol_df[,grep(pf_pattern,colnames(sep_idx_nvol_df))]
  pf_df1 <- data.frame(time=as.character(index(sep_ind_nvol_lst_mer)),pf_df)

  sep_idx_nvol_df1<-sep_idx_nvol_df[,-grep(pf_pattern,colnames(sep_idx_nvol_df))]

  gs4_auth(email = "coatle0@gmail.com")
  ssid<- "1GWW0Q1RgMNAvSG7S4OyrbXSpcSHDnMSmd2uTsmZyJJE"
  range_clear(ssid,sheet='tm_rt_pf')
  range_write(ssid,pf_df1,range="A1",col_names = TRUE,sheet = "tm_rt_pf")

  fssmb_ary<-unlist(fssmb_lst)
  fs_pattern<-paste(fssmb_ary,collapse = '|')
  fs_df<-sep_idx_nvol_df[,grep(fs_pattern,colnames(sep_idx_nvol_df))]
  fs_df1 <- data.frame(time=as.character(index(sep_ind_nvol_lst_mer)),fs_df)

  ifelse(!length(grep(fs_pattern,colnames(sep_idx_nvol_df1))),  sep_idx_nvol_df2<-sep_idx_nvol_df1,
         sep_idx_nvol_df2<-sep_idx_nvol_df1[,-grep(fs_pattern,colnames(sep_idx_nvol_df1))]);



  gs4_auth(email = "coatle0@gmail.com")
  ssid<- "1GWW0Q1RgMNAvSG7S4OyrbXSpcSHDnMSmd2uTsmZyJJE"
  range_clear(ssid,sheet='tm_rt_focus')
  range_write(ssid,fs_df1,range="A1",col_names = TRUE,sheet = "tm_rt_focus")

  ksmb_lst_ary<-unlist(ksmb_lst_sort[1:4])

  sep_top4_idx_nvol_lst <- sep_idx_nvol_lst[ksmb_lst_ary]
  sep_top4_idx_nvol_mer <- do.call(merge,sep_top4_idx_nvol_lst)

  sep_top4_idx_nvol_df <- coredata(sep_top4_idx_nvol_mer)

  idx_all_df1 <- data.frame(time=as.character(index(sep_top4_idx_nvol_mer)),sep_top4_idx_nvol_df)
  #idx_all_df2 <- data.frame(time=as.character(index(sep_ind_nvol_lst_mer)),sep_idx_nvol_df2[,31:dim(sep_idx_nvol_df2)[2]])

  gs4_auth(email = "coatle0@gmail.com")
  ssid<- "1GWW0Q1RgMNAvSG7S4OyrbXSpcSHDnMSmd2uTsmZyJJE"
  range_clear(ssid,sheet='tm_rt_sep1')
  range_write(ssid,idx_all_df1,range="A1",col_names = TRUE,sheet = "tm_rt_sep1")

  #gs4_auth(email = "coatle0@gmail.com")
  #ssid<- "1GWW0Q1RgMNAvSG7S4OyrbXSpcSHDnMSmd2uTsmZyJJE"
  #range_clear(ssid,sheet='tm_rt_sep2')
  #range_write(ssid,idx_all_df2,range="A1",col_names = TRUE,sheet = "tm_rt_sep2")
}


prices_vol_nor_idx_cal<-function(){
  idx_all <-mapply(function(X,Y,Z){ merge(X,Y) %>%
      `colnames<-`(paste0(Z,c('idx','vol')))} ,
      X=volmon_idx,Y=vol_nor_idx,Z=names(ksmb_lst),SIMPLIFY = FALSE)
  idx_sort <- order(sapply(idx_all,function(x) sum(tail(x[,1]))),decreasing=TRUE)
  idx_all<-idx_all[idx_sort]
  ksmb_lst_sort<-ksmb_lst[idx_sort]

  idx_all.xts <- do.call(merge,idx_all)
  idx_all.df <- data.frame(time=as.character(index(idx_all.xts)),coredata(idx_all.xts))


  gs4_auth(email = "coatle0@gmail.com")
  #ssid <- "1Edz1EPV6hqBM2tMKSkA3zNmysmugMrAg1u2H3fheXaM"
  ssid<- "1GWW0Q1RgMNAvSG7S4OyrbXSpcSHDnMSmd2uTsmZyJJE"
  range_clear(ssid,sheet='tm_rt')
  range_write(ssid,idx_all.df,range="A1",col_names = TRUE,sheet = "tm_rt")

  return(ksmb_lst_sort)
}


gen_vsdfm<- function(jm_code){
  tm_stamp <- read.csv("tm_stamp_fm.csv")
  tm_idx <- read.csv("tm_idx_fm.csv")

  lapply(jm_code,function(x){
    dut<-read.csv(paste0(x,'.csv'));
    dt<-ifelse(dut$time < 1000, paste(dut$date,'0',dut$time,sep=""),paste(dut$date,dut$time,sep=""));
    dt<-as.POSIXct(dt,format="%Y%m%d%H%M");
    print(x);
    dut_xts<-xts(dut[,3:8],dt);
    #cal mean and sd of vol (separated volume)
    dut_sd_lst<-lapply(t(tm_stamp),function(x){ dut_t<-dut_xts[x]$vol;
    dut_t_sd<-sd(dut_t);dut_t_mean <- mean(dut_t);
    c(mean(dut_t[!(dut_t > (dut_t_mean+3*dut_t_sd))]),sd(dut_t[!(dut_t$vol>(dut_t_mean+3*dut_t_sd))])*3)});
    #cal mean and sd of volume ( cummulative volume)
    dut_csd_lst<-lapply(t(tm_stamp),function(x){ dut_t<-dut_xts[x]$volume;
    dut_t_sd<-sd(dut_t);dut_t_mean <- mean(dut_t);
    c(mean(dut_t[!(dut_t > (dut_t_mean+3*dut_t_sd))]),sd(dut_t[!(dut_t$volume>(dut_t_mean+3*dut_t_sd))])*3)});

    #separated volume
    dut_sd_df <- as.data.frame(dut_sd_lst);
    dut_sd_dt <- t(dut_sd_df) %>% `colnames<-`(c('mean','sd3'))
    dut_sd_df_wt <- cbind(tm_idx,dut_sd_dt);

    #dut_sd_df <- t(dut_sd_df)*3

    write.csv(dut_sd_df_wt, file = paste0(x,"_vsdfm.csv"),row.names = FALSE,col.names = FALSE);
    assign(x,dut_xts,envir=tmenv);
    assign(paste0(x,"_vsdfm"),dut_sd_df_wt,envir=tmenv)
  })
}

