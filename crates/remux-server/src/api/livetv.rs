use crate::{OptionExt, ResultExt};
use axum::{
    Json,
    extract::{Path, State},
    http::HeaderMap,
    response::IntoResponse,
};
use axum_anyhow::ApiResult as Result;
use axum_extra::extract::Query;
use chrono::{Duration, Utc};
use http::StatusCode;
use remux_macros::{delete, get, patch, post, query};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    AppState,
    addons::dispatcharr_dvr::DispatcharrRecordingStatus,
    api, db,
    db::auth::{AdminSession, AuthSession, LiveTvManagementSession, TargetUser},
    services::{
        DvrService,
        dvr_service::{
            CreateSeriesTimerRequest, CreateTimerRequest, RecordingStatus,
            RecordingsFilter, TimerUpdate, TimersFilter, UpdateSeriesTimerRequest,
        },
    },
    stream::{HttpSource, StreamSource},
};

// --------------------------------------------------------------------------
// GET /livetv/info
// --------------------------------------------------------------------------

#[get("/livetv/info")]
pub async fn livetv_info(
    State(state): State<AppState>,
    _session: AuthSession,
) -> Result<impl IntoResponse> {
    let channel_filter = db::MediaFilter {
        kind: Some(vec![db::MediaKind::TvChannel]),
        ..Default::default()
    };
    let user_filter = db::UserFilter::default();
    let (channel_result, users) = tokio::join!(
        db::Media::get_by_filter(
            &state
                .ctx
                .db,
            &channel_filter
        ),
        db::User::get_by_filter(
            &state
                .ctx
                .db,
            &user_filter
        ),
    );
    let has_channels = !channel_result?
        .records
        .is_empty();
    let user_ids: Vec<String> = users?
        .records
        .into_iter()
        .map(|u| {
            u.id.to_string()
        })
        .collect();

    Ok(Json(serde_json::json!({
        "IsEnabled": has_channels,
        "EnabledUsers": user_ids,
    })))
}

// --------------------------------------------------------------------------
// GET /livetv/guideinfo
// --------------------------------------------------------------------------

#[get("/livetv/guideinfo")]
pub async fn livetv_guide_info(
    State(state): State<AppState>,
    _session: AuthSession,
) -> Result<impl IntoResponse> {
    use sqlx::Row as _;
    let row = sqlx::query(
        "SELECT MIN(live_start), MAX(live_end) FROM media WHERE kind = 'tv_program'",
    )
    .fetch_one(
        &state
            .ctx
            .db,
    )
    .await?;

    let now = Utc::now().naive_utc();
    let start = row
        .get::<Option<String>, _>(0)
        .unwrap_or_else(|| now.to_string());
    let end = row
        .get::<Option<String>, _>(1)
        .unwrap_or_else(|| (now + Duration::days(14)).to_string());

    let fmt = |s: String| s.replace(' ', "T") + "Z";
    Ok(Json(serde_json::json!({
        "StartDate": fmt(start),
        "EndDate":   fmt(end),
    })))
}

// --------------------------------------------------------------------------
// GET /livetv/channels
// --------------------------------------------------------------------------

#[query]
#[derive(Debug, Default)]
pub struct GetChannelsQuery {
    pub start_index: Option<u32>,
    pub limit: Option<u32>,
    pub is_favorite: Option<bool>,
}

#[get("/livetv/channels")]
pub async fn livetv_channels(
    State(state): State<AppState>,
    TargetUser(user): TargetUser,
    Query(q): Query<GetChannelsQuery>,
) -> Result<impl IntoResponse> {
    let user_id = user.id;
    let mut result = db::Media::get_by_filter(
        &state
            .ctx
            .db,
        &db::MediaFilter {
            kind: Some(vec![db::MediaKind::TvChannel]),
            enabled: Some(true),
            limit: q.limit,
            offset: q.start_index,
            total_count: true,
            include_user_state: true,
            user_id: Some(user_id),
            user_state: q
                .is_favorite
                .map(|favorite| db::UserMediaStateFilter {
                    user_id: Some(user_id),
                    favorite: Some(favorite),
                    ..Default::default()
                }),
            ..db::user_policy_filter(&user).unwrap_or_default()
        },
    )
    .await?;

    db::Media::attach_streams(
        &state
            .ctx
            .db,
        &mut result.records,
    )
    .await?;

    let dtos: Vec<_> = result
        .records
        .into_iter()
        .map(|m| api::db_media_to_item(m, false, &db::Translations::none()))
        .collect();
    Ok(Json(api::QueryResult {
        total_record_count: result.total_count as i64,
        start_index: q
            .start_index
            .unwrap_or(0) as i32,
        items: dtos,
    }))
}

// --------------------------------------------------------------------------
// GET /livetv/channels/{channelId}
// --------------------------------------------------------------------------

#[get("/livetv/channels/{channel_id}")]
pub async fn livetv_channel(
    State(state): State<AppState>,
    TargetUser(user): TargetUser,
    Path(channel_id): Path<Uuid>,
) -> Result<impl IntoResponse> {
    let media = db::Media::get_by_id(
        &state
            .ctx
            .db,
        &channel_id,
    )
    .await?
    .context_not_found("channel not found")?;
    // A channel the user's policy hides is not found, as on `/Items/{id}`.
    let hidden = media
        .is_hidden_by_policy(
            &state
                .ctx
                .db,
            &user,
        )
        .await?;
    let mut media = Some(media)
        .filter(|_| !hidden)
        .context_not_found("channel not found")?;
    media
        .user_state(
            &state
                .ctx
                .db,
            &user,
        )
        .await?;
    media.sources = Some(
        media
            .streams(
                &state
                    .ctx
                    .db,
            )
            .await?,
    );
    Ok(Json(api::db_media_to_item(
        media,
        false,
        &db::Translations::none(),
    )))
}

// --------------------------------------------------------------------------
// GET /livetv/programs/recommended
// --------------------------------------------------------------------------

#[query]
#[derive(Debug, Default)]
pub struct GetRecommendedQuery {
    #[serde(rename = "limit", alias = "Limit")]
    pub limit: Option<u32>,
}

#[get("/livetv/programs/recommended")]
pub async fn livetv_programs_recommended(
    State(state): State<AppState>,
    _session: AuthSession,
    TargetUser(user): TargetUser,
    Query(q): Query<GetRecommendedQuery>,
) -> Result<impl IntoResponse> {
    let now = Utc::now().naive_utc();
    let policy = user
        .policy
        .as_ref();
    let result = db::Media::get_by_filter(
        &state
            .ctx
            .db,
        &db::MediaFilter {
            kind: Some(vec![db::MediaKind::TvProgram]),
            parent_enabled: Some(true),
            min_end_date: Some(now),
            max_start_date: Some(now),
            sort_by_channel_order: true,
            limit: Some(
                q.limit
                    .unwrap_or(20),
            ),
            total_count: false,
            user_id: Some(user.id),
            max_parental_rating: policy.and_then(|p| p.max_parental_rating),
            blocked_tags: policy
                .map(|p| {
                    p.blocked_tags
                        .clone()
                })
                .filter(|v| !v.is_empty()),
            allowed_tags: policy
                .map(|p| {
                    p.allowed_tags
                        .clone()
                })
                .filter(|v| !v.is_empty()),
            policy_filter: policy
                .and_then(|p| {
                    p.filter_rules
                        .as_ref()
                })
                .cloned(),
            ..Default::default()
        },
    )
    .await?;

    let timers = DvrService::program_timers(&state.ctx, &result.records).await;
    let dtos: Vec<_> = result
        .records
        .into_iter()
        .map(|m| timers.to_item(m))
        .collect();
    Ok(Json(api::QueryResult {
        total_record_count: dtos.len() as i64,
        start_index: 0,
        items: dtos,
    }))
}

// --------------------------------------------------------------------------
// GET /livetv/programs
// --------------------------------------------------------------------------

#[query]
#[derive(Debug, Default)]
pub struct GetProgramsQuery {
    /// Accepts both repeated params (`channelIds=a&channelIds=b`) and a
    /// single comma-separated value (`channelIds=a,b`) for client compat.
    #[serde(rename = "channelIds", alias = "ChannelIds", default)]
    pub channel_ids: remux_sdks::CommaSeparatedList<Uuid>,
    #[serde(rename = "startIndex", alias = "StartIndex")]
    pub start_index: Option<u32>,
    // Jellyfin sends lowercase "limit" on this endpoint (unlike most others)
    #[serde(rename = "limit", alias = "Limit")]
    pub limit: Option<u32>,
    #[serde(rename = "HasAired")]
    pub has_aired: Option<bool>,
    #[serde(rename = "EnableTotalRecordCount")]
    pub enable_total_record_count: Option<bool>,
    #[serde(rename = "minEndDate", alias = "MinEndDate")]
    pub min_end_date: Option<String>,
    #[serde(rename = "maxStartDate", alias = "MaxStartDate")]
    pub max_start_date: Option<String>,
    #[serde(rename = "isMovie", alias = "IsMovie")]
    pub is_movie: Option<bool>,
    #[serde(rename = "isSeries", alias = "IsSeries")]
    pub is_series: Option<bool>,
    #[serde(rename = "isNews", alias = "IsNews")]
    pub is_news: Option<bool>,
    #[serde(rename = "isKids", alias = "IsKids")]
    pub is_kids: Option<bool>,
    #[serde(rename = "isSports", alias = "IsSports")]
    pub is_sports: Option<bool>,
    #[serde(rename = "LibrarySeriesId")]
    pub library_series_id: Option<String>,
}

#[get("/livetv/programs")]
pub async fn livetv_programs(
    State(state): State<AppState>,
    _session: AuthSession,
    TargetUser(user): TargetUser,
    Query(q): Query<GetProgramsQuery>,
) -> Result<impl IntoResponse> {
    if q.library_series_id
        .is_some()
    {
        return Ok(Json(api::QueryResult {
            total_record_count: 0,
            start_index: 0,
            items: vec![],
        }));
    }

    let channel_ids: Vec<Uuid> = q
        .channel_ids
        .to_vec();

    let parse_dt = |s: &str| {
        chrono::DateTime::parse_from_rfc3339(s)
            .ok()
            .map(|dt| dt.naive_utc())
    };

    let mut program_kinds = vec![];
    if q.is_movie == Some(true) {
        program_kinds.push(db::ProgramKind::Movie);
    }
    if q.is_series == Some(true) {
        program_kinds.push(db::ProgramKind::Series);
    }
    if q.is_news == Some(true) {
        program_kinds.push(db::ProgramKind::News);
    }
    if q.is_kids == Some(true) {
        program_kinds.push(db::ProgramKind::Kids);
    }
    if q.is_sports == Some(true) {
        program_kinds.push(db::ProgramKind::Sports);
    }

    let policy = user
        .policy
        .as_ref();
    let mut filter = db::MediaFilter {
        kind: Some(vec![db::MediaKind::TvProgram]),
        limit: q.limit,
        offset: q.start_index,
        total_count: q
            .enable_total_record_count
            .unwrap_or(true),
        has_aired: q.has_aired,
        parent_enabled: Some(true),
        min_end_date: q
            .min_end_date
            .as_deref()
            .and_then(parse_dt),
        max_start_date: q
            .max_start_date
            .as_deref()
            .and_then(parse_dt),
        program_kinds: if program_kinds.is_empty() {
            None
        } else {
            Some(program_kinds)
        },
        // Jellyfin defaults guide queries to StartDate ascending when clients
        // do not request an explicit order.
        sort_by: vec![api::ItemSortBy::StartDate],
        sort_order: vec![api::SortOrder::Ascending],
        user_id: Some(user.id),
        max_parental_rating: policy.and_then(|p| p.max_parental_rating),
        blocked_tags: policy
            .map(|p| {
                p.blocked_tags
                    .clone()
            })
            .filter(|v| !v.is_empty()),
        allowed_tags: policy
            .map(|p| {
                p.allowed_tags
                    .clone()
            })
            .filter(|v| !v.is_empty()),
        policy_filter: policy
            .and_then(|p| {
                p.filter_rules
                    .as_ref()
            })
            .cloned(),
        ..Default::default()
    };

    match channel_ids.len() {
        1 => filter.parent_id = Some(channel_ids[0]),
        n if n > 1 => filter.parent_ids = Some(channel_ids),
        _ => {}
    }

    let result = db::Media::get_by_filter(
        &state
            .ctx
            .db,
        &filter,
    )
    .await?;

    let timers = DvrService::program_timers(&state.ctx, &result.records).await;
    let dtos: Vec<_> = result
        .records
        .into_iter()
        .map(|m| timers.to_item(m))
        .collect();
    Ok(Json(api::QueryResult {
        total_record_count: result.total_count as i64,
        start_index: q
            .start_index
            .unwrap_or(0) as i32,
        items: dtos,
    }))
}

// --------------------------------------------------------------------------
// POST /livetv/programs
// --------------------------------------------------------------------------

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct GetProgramsBody {
    #[serde(rename = "channelIds", alias = "ChannelIds", default)]
    pub channel_ids: remux_sdks::CommaSeparatedList<Uuid>,
    pub start_index: Option<u32>,
    pub limit: Option<u32>,
    pub has_aired: Option<bool>,
    pub enable_total_record_count: Option<bool>,
    pub min_end_date: Option<String>,
    pub max_start_date: Option<String>,
}

#[post("/livetv/programs")]
pub async fn livetv_programs_post(
    State(state): State<AppState>,
    session: AuthSession,
    Json(body): Json<GetProgramsBody>,
) -> Result<impl IntoResponse> {
    let parse_dt = |s: &str| {
        chrono::DateTime::parse_from_rfc3339(s)
            .ok()
            .map(|dt| dt.naive_utc())
    };

    let policy = session
        .user
        .policy
        .as_ref();
    let mut filter = db::MediaFilter {
        kind: Some(vec![db::MediaKind::TvProgram]),
        limit: body.limit,
        offset: body.start_index,
        total_count: body
            .enable_total_record_count
            .unwrap_or(true),
        has_aired: body.has_aired,
        parent_enabled: Some(true),
        min_end_date: body
            .min_end_date
            .as_deref()
            .and_then(parse_dt),
        max_start_date: body
            .max_start_date
            .as_deref()
            .and_then(parse_dt),
        // Match Jellyfin's default guide ordering for the POST variant too.
        sort_by: vec![api::ItemSortBy::StartDate],
        sort_order: vec![api::SortOrder::Ascending],
        user_id: Some(
            session
                .user
                .id,
        ),
        max_parental_rating: policy.and_then(|p| p.max_parental_rating),
        blocked_tags: policy
            .map(|p| {
                p.blocked_tags
                    .clone()
            })
            .filter(|v| !v.is_empty()),
        allowed_tags: policy
            .map(|p| {
                p.allowed_tags
                    .clone()
            })
            .filter(|v| !v.is_empty()),
        policy_filter: policy
            .and_then(|p| {
                p.filter_rules
                    .as_ref()
            })
            .cloned(),
        ..Default::default()
    };

    match body
        .channel_ids
        .len()
    {
        1 => filter.parent_id = Some(body.channel_ids[0]),
        n if n > 1 => {
            filter.parent_ids = Some(
                body.channel_ids
                    .to_vec(),
            )
        }
        _ => {}
    }

    let result = db::Media::get_by_filter(
        &state
            .ctx
            .db,
        &filter,
    )
    .await?;

    let timers = DvrService::program_timers(&state.ctx, &result.records).await;
    let dtos: Vec<_> = result
        .records
        .into_iter()
        .map(|m| timers.to_item(m))
        .collect();
    Ok(Json(api::QueryResult {
        total_record_count: result.total_count as i64,
        start_index: body
            .start_index
            .unwrap_or(0) as i32,
        items: dtos,
    }))
}

// --------------------------------------------------------------------------
// GET /livetv/seriestimers
// --------------------------------------------------------------------------

#[get("/livetv/seriestimers")]
pub async fn livetv_series_timers(
    State(state): State<AppState>,
    _session: AuthSession,
) -> Result<impl IntoResponse> {
    let items = DvrService::list_series_timers(&state.ctx).await?;
    Ok(Json(api::QueryResult {
        total_record_count: items.len() as i64,
        start_index: 0,
        items,
    }))
}

// --------------------------------------------------------------------------
// POST /livetv/seriestimers
// --------------------------------------------------------------------------

#[post("/livetv/seriestimers")]
pub async fn livetv_create_series_timer(
    State(state): State<AppState>,
    _session: LiveTvManagementSession,
    Json(body): Json<CreateSeriesTimerRequest>,
) -> Result<impl IntoResponse> {
    let created = DvrService::create_series_timer(&state.ctx, body).await;
    DvrService::invalidate_program_timers();
    created?;
    Ok(StatusCode::NO_CONTENT)
}

// --------------------------------------------------------------------------
// GET /livetv/seriestimers/{timerId}
// --------------------------------------------------------------------------

#[get("/livetv/seriestimers/{timer_id}")]
pub async fn livetv_get_series_timer(
    State(state): State<AppState>,
    _session: AuthSession,
    Path(timer_id): Path<String>,
) -> Result<impl IntoResponse> {
    let found = DvrService::get_series_timer(&state.ctx, &timer_id)
        .await?
        .context_not_found("series timer not found")?;
    Ok(Json(found))
}

// --------------------------------------------------------------------------
// POST /livetv/seriestimers/{timerId}
// --------------------------------------------------------------------------

#[post("/livetv/seriestimers/{timer_id}")]
pub async fn livetv_update_series_timer(
    State(state): State<AppState>,
    _session: LiveTvManagementSession,
    Path(timer_id): Path<String>,
    Json(body): Json<UpdateSeriesTimerRequest>,
) -> Result<impl IntoResponse> {
    let updated = DvrService::update_series_timer(&state.ctx, &timer_id, body).await;
    DvrService::invalidate_program_timers();
    if updated? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Ok(StatusCode::NOT_FOUND)
    }
}

// --------------------------------------------------------------------------
// DELETE /livetv/seriestimers/{timerId}
// --------------------------------------------------------------------------

#[delete("/livetv/seriestimers/{timer_id}")]
pub async fn livetv_delete_series_timer(
    State(state): State<AppState>,
    _session: LiveTvManagementSession,
    Path(timer_id): Path<String>,
) -> Result<impl IntoResponse> {
    let deleted = DvrService::delete_series_timer(&state.ctx, &timer_id).await;
    DvrService::invalidate_program_timers();
    if deleted? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Ok(StatusCode::NOT_FOUND)
    }
}

// --------------------------------------------------------------------------
// GET /livetv/timers
// --------------------------------------------------------------------------

#[query]
#[derive(Debug, Default)]
pub struct GetTimersQuery {
    pub channel_id: Option<Uuid>,
    pub series_timer_id: Option<String>,
    pub is_active: Option<bool>,
    pub is_scheduled: Option<bool>,
}

#[get("/livetv/timers")]
pub async fn livetv_timers(
    State(state): State<AppState>,
    _session: AuthSession,
    Query(q): Query<GetTimersQuery>,
) -> Result<impl IntoResponse> {
    let items = DvrService::list_timers(
        &state.ctx,
        &TimersFilter {
            channel_id: q.channel_id,
            series_timer_id: q.series_timer_id,
            is_active: q.is_active,
            is_scheduled: q.is_scheduled,
        },
    )
    .await?;
    Ok(Json(api::QueryResult {
        total_record_count: items.len() as i64,
        start_index: 0,
        items,
    }))
}

// --------------------------------------------------------------------------
// POST /livetv/timers
// --------------------------------------------------------------------------

#[post("/livetv/timers")]
pub async fn livetv_create_timer(
    State(state): State<AppState>,
    _session: LiveTvManagementSession,
    Json(body): Json<CreateTimerRequest>,
) -> Result<impl IntoResponse> {
    body.validate_fixture()?;
    let created = DvrService::create_timer(&state.ctx, body).await;
    DvrService::invalidate_program_timers();
    created?;
    Ok(StatusCode::NO_CONTENT)
}

// --------------------------------------------------------------------------
// GET /livetv/timers/{timerId}
// --------------------------------------------------------------------------

#[get("/livetv/timers/{timer_id}")]
pub async fn livetv_get_timer(
    State(state): State<AppState>,
    _session: AuthSession,
    Path(timer_id): Path<String>,
) -> Result<impl IntoResponse> {
    let timer_id = DvrService::resolve_timer_id(&state.ctx, &timer_id)
        .await
        .context_not_found("timer not found")?;
    let timer = DvrService::get_timer(&state.ctx, timer_id)
        .await?
        .context_not_found("timer not found")?;
    Ok(Json(timer))
}

// --------------------------------------------------------------------------
// POST /livetv/timers/{timerId}
// --------------------------------------------------------------------------

#[post("/livetv/timers/{timer_id}")]
pub async fn livetv_update_timer(
    State(state): State<AppState>,
    _session: LiveTvManagementSession,
    Path(timer_id): Path<String>,
    Json(body): Json<CreateTimerRequest>,
) -> Result<impl IntoResponse> {
    let Some(timer_id) = DvrService::resolve_timer_id(&state.ctx, &timer_id).await
    else {
        return Ok(StatusCode::NOT_FOUND);
    };
    let updated = DvrService::update_timer(&state.ctx, timer_id, body).await;
    DvrService::invalidate_program_timers();
    Ok(match updated? {
        TimerUpdate::Updated => StatusCode::NO_CONTENT,
        TimerUpdate::NotFound => StatusCode::NOT_FOUND,
        TimerUpdate::AlreadyStarted => StatusCode::CONFLICT,
    })
}

// --------------------------------------------------------------------------
// DELETE /livetv/timers/{timerId}
// --------------------------------------------------------------------------

#[delete("/livetv/timers/{timer_id}")]
pub async fn livetv_delete_timer(
    State(state): State<AppState>,
    _session: LiveTvManagementSession,
    Path(timer_id): Path<String>,
) -> Result<impl IntoResponse> {
    let Some(timer_id) = DvrService::resolve_timer_id(&state.ctx, &timer_id).await
    else {
        return Ok(StatusCode::NOT_FOUND);
    };
    let deleted = DvrService::delete_timer(&state.ctx, timer_id).await;
    DvrService::invalidate_program_timers();
    if deleted? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Ok(StatusCode::NOT_FOUND)
    }
}

// --------------------------------------------------------------------------
// GET /livetv/timers/defaults
// --------------------------------------------------------------------------

#[query]
pub struct TimerDefaultsQuery {
    #[serde(rename = "programId")]
    program_id: Option<Uuid>,
}

#[get("/livetv/timers/defaults")]
pub async fn livetv_timer_defaults(
    _session: AuthSession,
    Query(q): Query<TimerDefaultsQuery>,
) -> Result<impl IntoResponse> {
    #[derive(Serialize)]
    #[serde(rename_all = "PascalCase")]
    struct TimerDefaults {
        id: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        program_id: Option<String>,
        pre_padding_seconds: i32,
        post_padding_seconds: i32,
        is_pre_padding_required: bool,
        is_post_padding_required: bool,
        priority: i32,
    }
    Ok(Json(TimerDefaults {
        id: String::new(),
        program_id: q
            .program_id
            .map(|id| id.to_string()),
        pre_padding_seconds: 0,
        post_padding_seconds: 0,
        is_pre_padding_required: false,
        is_post_padding_required: false,
        priority: 0,
    }))
}

// --------------------------------------------------------------------------
// GET /livetv/recordings/folders
// --------------------------------------------------------------------------

#[get("/livetv/recordings/folders")]
pub async fn livetv_recording_folders(
    _session: AuthSession,
) -> Result<impl IntoResponse> {
    Ok(Json(api::QueryResult::<api::BaseItemDto> {
        total_record_count: 0,
        start_index: 0,
        items: vec![],
    }))
}

// --------------------------------------------------------------------------
// GET /livetv/recordings
// --------------------------------------------------------------------------

#[query]
#[derive(Debug, Default)]
pub struct GetRecordingsQuery {
    pub channel_id: Option<Uuid>,
    pub status: Option<RecordingStatus>,
    pub is_in_progress: Option<bool>,
    pub is_movie: Option<bool>,
    pub is_series: Option<bool>,
    pub is_kids: Option<bool>,
    pub is_sports: Option<bool>,
    pub is_news: Option<bool>,
    pub start_index: Option<usize>,
    pub limit: Option<usize>,
}

#[get("/livetv/recordings")]
pub async fn livetv_recordings(
    State(state): State<AppState>,
    _session: AuthSession,
    Query(q): Query<GetRecordingsQuery>,
) -> Result<impl IntoResponse> {
    let start_index = q
        .start_index
        .unwrap_or(0);
    // Recordings carry no genre flags, so no recording is a movie, series,
    // kids, sports or news item.
    let wants_category = [q.is_movie, q.is_series, q.is_kids, q.is_sports, q.is_news]
        .contains(&Some(true));
    let items = if wants_category {
        vec![]
    } else {
        DvrService::list_recordings(
            &state.ctx,
            &RecordingsFilter {
                channel_id: q.channel_id,
                status: q.status,
                is_in_progress: q.is_in_progress,
            },
        )
        .await?
    };
    let total_record_count = items.len() as i64;
    let items = items
        .into_iter()
        .skip(start_index)
        .take(
            q.limit
                .unwrap_or(usize::MAX),
        )
        .collect();
    Ok(Json(api::QueryResult {
        total_record_count,
        start_index: start_index as i32,
        items,
    }))
}

// --------------------------------------------------------------------------
// GET /livetv/recordings/groups
// --------------------------------------------------------------------------

#[get("/livetv/recordings/groups")]
pub async fn livetv_recording_groups(
    _session: AuthSession,
) -> Result<impl IntoResponse> {
    Ok(Json(api::QueryResult::<api::BaseItemDto> {
        total_record_count: 0,
        start_index: 0,
        items: vec![],
    }))
}

// --------------------------------------------------------------------------
// GET /livetv/recordings/groups/{groupId}
// --------------------------------------------------------------------------

#[get("/livetv/recordings/groups/{group_id}")]
pub async fn livetv_recording_group(
    _session: AuthSession,
    Path(_group_id): Path<Uuid>,
) -> Result<impl IntoResponse> {
    Ok(StatusCode::NOT_FOUND)
}

// --------------------------------------------------------------------------
// GET /livetv/recordings/series
// --------------------------------------------------------------------------

#[get("/livetv/recordings/series")]
pub async fn livetv_recordings_series(
    _session: AuthSession,
) -> Result<impl IntoResponse> {
    Ok(Json(api::QueryResult::<api::BaseItemDto> {
        total_record_count: 0,
        start_index: 0,
        items: vec![],
    }))
}

// --------------------------------------------------------------------------
// GET + DELETE /livetv/recordings/{recordingId}
// --------------------------------------------------------------------------

#[get("/livetv/recordings/{recording_id}")]
pub async fn livetv_recording(
    State(state): State<AppState>,
    _session: AuthSession,
    Path(recording_id): Path<Uuid>,
) -> Result<impl IntoResponse> {
    let item = DvrService::get_recording(&state.ctx, recording_id)
        .await?
        .context_not_found("recording not found")?;
    Ok(Json(item))
}

#[delete("/livetv/recordings/{recording_id}")]
pub async fn livetv_delete_recording(
    State(state): State<AppState>,
    _session: LiveTvManagementSession,
    Path(recording_id): Path<Uuid>,
) -> Result<impl IntoResponse> {
    let deleted = DvrService::delete_recording(&state.ctx, recording_id).await;
    DvrService::invalidate_program_timers();
    if deleted? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Ok(StatusCode::NOT_FOUND)
    }
}

// --------------------------------------------------------------------------
// GET /livetv/liverecordings/{recordingId}/stream
// --------------------------------------------------------------------------

#[get("/livetv/liverecordings/{recording_id}/stream")]
pub async fn livetv_live_recording_stream(
    State(state): State<AppState>,
    Path(recording_id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<impl IntoResponse> {
    let Some((cfg, rec)) =
        DvrService::recording_playback_target(&state.ctx, recording_id).await?
    else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };
    let Some(file_url) = rec.file_url() else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };
    let Some(url) = recording_url(&cfg.base_url, file_url) else {
        tracing::warn!(%recording_id, "recording file URL is outside its Dispatcharr instance");
        return Ok(StatusCode::NOT_FOUND.into_response());
    };

    if file_url.contains("/hls/") || file_url.ends_with(".m3u8") {
        let resp = crate::addons::dispatcharr::CLIENT
            .get(&url)
            .header("X-API-Key", &cfg.api_key)
            .send()
            .await
            .context_bad_request("upstream HLS request failed")?
            .error_for_status()
            .context_bad_request("upstream HLS request failed")?
            .text()
            .await
            .context_bad_request("failed reading upstream playlist")?;
        // Only a recording still being written can grow.
        let growth = (rec.status() == DispatcharrRecordingStatus::Recording
            && rec.end_time > Utc::now())
        .then(|| Growth {
            scheduled_secs: (rec.end_time - rec.start_time).num_milliseconds() as f64
                / 1000.0,
            elapsed_secs: ((Utc::now() - rec.start_time).num_milliseconds() as f64
                / 1000.0)
                .max(0.0),
        });
        return Ok((
            [(http::header::CONTENT_TYPE, "application/vnd.apple.mpegurl")],
            recording_vod_playlist(&resp, recording_id, growth),
        )
            .into_response());
    }

    let source = HttpSource {
        url,
        request_headers: std::collections::HashMap::from([(
            "X-API-Key".to_string(),
            cfg.api_key,
        )]),
        response_headers: Default::default(),
    };
    Ok(source
        .serve(&state, &headers)
        .await?
        .into_response())
}

/// The URL a recording's `file_url` names on the instance at `base_url`, or
/// `None` if it points anywhere else. Dispatcharr supplies `file_url`, and the
/// request to it carries the instance's API key.
fn recording_url(base_url: &str, file_url: &str) -> Option<String> {
    let candidate = if file_url.starts_with('/') && !file_url.starts_with("//") {
        format!("{base_url}{file_url}")
    } else {
        file_url.to_string()
    };
    let base = url::Url::parse(base_url).ok()?;
    let resolved = url::Url::parse(&candidate).ok()?;
    (resolved.origin() == base.origin()
        && resolved
            .path()
            .starts_with(
                base.path()
                    .trim_end_matches('/'),
            ))
    .then(|| resolved.to_string())
}

/// How far a recording that is still being written is expected to grow.
struct Growth {
    /// Length between the recording's scheduled start and end.
    scheduled_secs: f64,
    /// Time since the scheduled start.
    elapsed_secs: f64,
}

/// Rewrites Dispatcharr's live playlist into a finite VOD one, with segment
/// URIs pointed at the segment proxy.
///
/// Given `growth`, it is padded to the recording's expected length with
/// not-yet-written segments, continuing Dispatcharr's `seg_NNNNN.ts` numbering
/// at the mean duration of the real ones.
fn recording_vod_playlist(
    upstream: &str,
    recording_id: Uuid,
    growth: Option<Growth>,
) -> String {
    let route = |seg: &str| format!("/livetv/liverecordings/{recording_id}/hls/{seg}");
    let mut out: Vec<String> = Vec::new();
    let mut durations: Vec<f64> = Vec::new();
    let mut last_segment: Option<String> = None;
    let mut target_duration = 4.0_f64;
    // Where the segment entry being read began in `out`, and whether it added
    // a duration.
    let mut entry: Option<(usize, bool)> = None;

    for line in upstream
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
    {
        if line.starts_with("#EXT-X-PLAYLIST-TYPE")
            || line.starts_with("#EXT-X-ENDLIST")
        {
            continue;
        }
        if let Some(rest) = line.strip_prefix("#EXTINF:") {
            let duration = rest
                .split(',')
                .next()
                .and_then(|d| {
                    d.trim()
                        .parse::<f64>()
                        .ok()
                });
            entry = Some((out.len(), duration.is_some()));
            durations.extend(duration);
        } else if let Some(rest) = line.strip_prefix("#EXT-X-TARGETDURATION:") {
            target_duration = rest
                .trim()
                .parse()
                .unwrap_or(target_duration);
        }
        if line.starts_with('#') {
            out.push(line.to_string());
        } else {
            // Only the file name is kept from Dispatcharr's absolute URI and
            // any `?token=` on it.
            let seg = line
                .rsplit('/')
                .next()
                .unwrap_or(line)
                .split(['?', '#'])
                .next()
                .unwrap_or_default();
            // A name the segment proxy would refuse is left out, along with
            // the `#EXTINF` and any tags that described it.
            let entry = entry.take();
            let Ok(seg) = seg.parse::<SegmentName>() else {
                if let Some((start, has_duration)) = entry {
                    out.truncate(start);
                    if has_duration {
                        durations.pop();
                    }
                }
                tracing::warn!(%recording_id, "skipping a recording segment with an unusable name");
                continue;
            };
            let seg = seg.to_string();
            out.push(route(&seg));
            last_segment = Some(seg);
        }
    }
    out.insert(
        usize::from(
            out.first()
                .is_some_and(|l| l == "#EXTM3U"),
        ),
        "#EXT-X-PLAYLIST-TYPE:VOD".to_string(),
    );

    if let Some(growth) = growth {
        // `seg_00017.ts` -> ("seg_", 17, width 5, ".ts"). A name that doesn't
        // follow that shape can't be continued, so the playlist stays a snapshot.
        let (prefix, next, width, ext) = match &last_segment {
            None => ("seg_".to_string(), 0, 5, ".ts".to_string()),
            Some(seg) => {
                let Some((stem, ext)) = seg.rsplit_once('.') else {
                    return finish_playlist(out);
                };
                let digits = stem
                    .chars()
                    .rev()
                    .take_while(char::is_ascii_digit)
                    .count();
                let (prefix, number) = stem.split_at(stem.len() - digits);
                let Ok(n) = number.parse::<u64>() else {
                    return finish_playlist(out);
                };
                (prefix.to_string(), n + 1, digits, format!(".{ext}"))
            }
        };
        let mean = if durations.is_empty() {
            target_duration
        } else {
            durations
                .iter()
                .sum::<f64>()
                / durations.len() as f64
        };
        // Dispatcharr records a roughly constant lead ahead of the wall
        // clock, so it overruns its scheduled length by that much; carry the
        // lead measured so far or the tail is cut off.
        let recorded = durations
            .iter()
            .sum::<f64>();
        let lead = (recorded - growth.elapsed_secs).max(0.0);
        let remaining = growth.scheduled_secs + lead - recorded;
        if mean > 0.0 && remaining > 0.5 {
            let count = ((remaining / mean).ceil() as u64).min(MAX_PADDED_SEGMENTS);
            for k in 0..count {
                // The last one takes whatever is left, so the total matches.
                let d = if k + 1 == count {
                    (remaining - (count - 1) as f64 * mean).max(0.001)
                } else {
                    mean
                };
                out.push(format!("#EXTINF:{d:.6},"));
                out.push(route(&format!("{prefix}{:0width$}{ext}", next + k)));
            }
        }
    }
    finish_playlist(out)
}

fn finish_playlist(mut lines: Vec<String>) -> String {
    lines.push("#EXT-X-ENDLIST".to_string());
    let mut playlist = lines.join("\n");
    playlist.push('\n');
    playlist
}

/// Upper bound on how many not-yet-written segments a playlist is padded
/// with (~22 hours at 4 s), so a bogus schedule can't build a huge playlist.
const MAX_PADDED_SEGMENTS: u64 = 20_000;

/// How long a request for an unwritten segment is held, and its poll
/// interval. A client with a shorter HTTP timeout errors first.
const SEGMENT_WAIT: std::time::Duration = std::time::Duration::from_secs(60);
const SEGMENT_POLL: std::time::Duration = std::time::Duration::from_millis(500);

/// One `seg_00001.ts`-shaped filename under a recording's HLS directory.
///
/// It goes into an upstream URL that carries `X-API-Key`, and `Path` hands it
/// over percent-decoded, so anything that could leave the HLS directory
/// (`..`, `/`) is refused.
struct SegmentName(String);

impl std::str::FromStr for SegmentName {
    type Err = ();

    fn from_str(raw: &str) -> std::result::Result<Self, Self::Err> {
        let shaped = !raw.is_empty()
            && raw.len() <= 128
            && !raw.starts_with('.')
            && raw
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
        shaped
            .then(|| Self(raw.to_owned()))
            .ok_or(())
    }
}

impl std::fmt::Display for SegmentName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0
            .fmt(f)
    }
}

// --------------------------------------------------------------------------
// GET /livetv/liverecordings/{recordingId}/hls/{segPath}
// --------------------------------------------------------------------------

#[get("/livetv/liverecordings/{recording_id}/hls/{seg_path}")]
pub async fn livetv_recording_hls_segment(
    State(state): State<AppState>,
    Path((recording_id, seg_path)): Path<(Uuid, String)>,
    headers: HeaderMap,
) -> Result<impl IntoResponse> {
    let Ok(seg_path) = seg_path.parse::<SegmentName>() else {
        return Ok(StatusCode::BAD_REQUEST.into_response());
    };
    let Some((cfg, rec)) =
        DvrService::recording_playback_target(&state.ctx, recording_id).await?
    else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };
    let url = format!(
        "{}/api/channels/recordings/{}/hls/{seg_path}",
        cfg.base_url, rec.id
    );
    if rec.status() == DispatcharrRecordingStatus::Recording {
        wait_for_segment(&url, &cfg.api_key, SEGMENT_WAIT, SEGMENT_POLL, || async {
            matches!(
                DvrService::recording_playback_target(&state.ctx, recording_id).await,
                Ok(Some((_, rec))) if rec.status() == DispatcharrRecordingStatus::Recording
            )
        })
        .await;
    }
    let source = HttpSource {
        url,
        request_headers: std::collections::HashMap::from([(
            "X-API-Key".to_string(),
            cfg.api_key,
        )]),
        response_headers: Default::default(),
    };
    Ok(source
        .serve(&state, &headers)
        .await?
        .into_response())
}

/// Holds the request while Dispatcharr 404s a segment the padded playlist
/// lists but has not written yet. Returns once the segment exists,
/// `still_running` reports the recording has stopped, or `wait` elapses.
async fn wait_for_segment<F, Fut>(
    url: &str,
    api_key: &str,
    wait: std::time::Duration,
    poll: std::time::Duration,
    still_running: F,
) where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + wait;
    let mut polls = 0u32;
    loop {
        let missing = crate::addons::dispatcharr::CLIENT
            .head(url)
            .header("X-API-Key", api_key)
            .send()
            .await
            .is_ok_and(|r| r.status() == StatusCode::NOT_FOUND);
        if !missing || tokio::time::Instant::now() >= deadline {
            return;
        }
        tokio::time::sleep(poll).await;
        polls += 1;
        if polls % 10 == 0 && !still_running().await {
            return;
        }
    }
}

// --------------------------------------------------------------------------
// GET /livetv/programs/{programId}
// --------------------------------------------------------------------------

#[get("/livetv/programs/{program_id}")]
pub async fn livetv_program(
    State(state): State<AppState>,
    _session: AuthSession,
    Path(program_id): Path<Uuid>,
) -> Result<impl IntoResponse> {
    let media = db::Media::get_by_id(
        &state
            .ctx
            .db,
        &program_id,
    )
    .await?
    .context_not_found("program not found")?;
    let mut records = vec![media];
    db::Media::preload_parents(
        &state
            .ctx
            .db,
        &mut records,
    )
    .await;
    let timers = DvrService::program_timers(&state.ctx, &records).await;
    Ok(Json(timers.to_item(records.remove(0))))
}

// --------------------------------------------------------------------------
// GET /livetv/tunerhosts  (stub — sources now managed as addons)
// --------------------------------------------------------------------------

#[get("/livetv/tunerhosts")]
pub async fn livetv_tuner_hosts(
    _state: State<AppState>,
    _session: AdminSession,
) -> Result<impl IntoResponse> {
    Ok(Json(serde_json::json!([])))
}

// --------------------------------------------------------------------------
// POST /livetv/tunerhosts  (stub)
// --------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct TunerHostInfo {
    pub id: Option<String>,
    #[serde(rename = "FriendlyName")]
    pub friendly_name: Option<String>,
    pub url: Option<String>,
    #[serde(rename = "Type")]
    pub type_: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
}

#[post("/livetv/tunerhosts")]
pub async fn livetv_add_tuner_host(
    _state: State<AppState>,
    _session: AdminSession,
    _body: Json<TunerHostInfo>,
) -> Result<impl IntoResponse> {
    Ok(StatusCode::NOT_IMPLEMENTED)
}

// --------------------------------------------------------------------------
// DELETE /livetv/tunerhosts  (stub)
// --------------------------------------------------------------------------

#[query]
#[derive(Debug)]
pub struct DeleteTunerQuery {
    pub id: Uuid,
}

#[delete("/livetv/tunerhosts")]
pub async fn livetv_delete_tuner_host(
    _state: State<AppState>,
    _session: AdminSession,
    _q: Query<DeleteTunerQuery>,
) -> Result<impl IntoResponse> {
    Ok(StatusCode::NOT_IMPLEMENTED)
}

// --------------------------------------------------------------------------
// GET /livetv/tunerhosts/default
// --------------------------------------------------------------------------

#[get("/livetv/tunerhosts/default")]
pub async fn livetv_tuner_host_default(
    _state: State<AppState>,
    _session: AdminSession,
    Query(q): Query<std::collections::HashMap<String, String>>,
) -> Result<impl IntoResponse> {
    let ty = q
        .get("type")
        .cloned()
        .unwrap_or_else(|| "m3u".to_string());
    Ok(Json(serde_json::json!({
        "Id": "",
        "Url": "",
        "FriendlyName": "",
        "Type": ty,
        "Status": "Online",
        "RefreshKey": "",
    })))
}

// --------------------------------------------------------------------------
// GET /remux/iptv/epgsources
// --------------------------------------------------------------------------

#[get("/remux/iptv/epgsources")]
pub async fn remux_epg_sources(
    State(state): State<AppState>,
    _session: AdminSession,
) -> Result<impl IntoResponse> {
    let sources = db::EpgSource::get_all(
        &state
            .ctx
            .db,
    )
    .await?;
    Ok(Json(
        sources
            .iter()
            .map(epg_source_to_dto)
            .collect::<Vec<_>>(),
    ))
}

// --------------------------------------------------------------------------
// POST /remux/iptv/epgsources  (create or update by Id)
// --------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct EpgSourcePayload {
    pub id: Option<String>,
    pub name: String,
    pub url: String,
}

#[post("/remux/iptv/epgsources")]
pub async fn remux_save_epg_source(
    State(state): State<AppState>,
    _session: AdminSession,
    Json(body): Json<EpgSourcePayload>,
) -> Result<impl IntoResponse> {
    let id = body
        .id
        .as_deref()
        .and_then(|s| Uuid::parse_str(s).ok())
        .unwrap_or_else(crate::common::get_uuid);

    let source = db::EpgSource {
        id,
        name: body.name,
        url: body.url,
        ..Default::default()
    };
    source
        .save(
            &state
                .ctx
                .db,
        )
        .await?;
    Ok((StatusCode::OK, Json(epg_source_to_dto(&source))))
}

// --------------------------------------------------------------------------
// DELETE /remux/iptv/epgsources  (?id=...)
// --------------------------------------------------------------------------

#[query]
#[derive(Debug)]
pub struct DeleteEpgQuery {
    pub id: Uuid,
}

#[delete("/remux/iptv/epgsources")]
pub async fn remux_delete_epg_source(
    State(state): State<AppState>,
    _session: AdminSession,
    Query(q): Query<DeleteEpgQuery>,
) -> Result<impl IntoResponse> {
    db::EpgSource::delete(
        &state
            .ctx
            .db,
        &q.id,
    )
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

// --------------------------------------------------------------------------
// GET /remux/iptv/channels  (all channels, including disabled)
// --------------------------------------------------------------------------

#[query]
#[derive(Debug, Default)]
pub struct GetAllChannelsQuery {
    pub limit: Option<u32>,
    pub offset: Option<u32>,
    pub search: Option<String>,
    pub enabled: Option<bool>,
    pub country: Option<String>,
    pub group: Option<String>,
    pub sort: Option<String>,
}

#[get("/remux/iptv/channels")]
pub async fn remux_iptv_channels(
    State(state): State<AppState>,
    _session: AdminSession,
    Query(q): Query<GetAllChannelsQuery>,
) -> Result<impl IntoResponse> {
    let sort_by = match q
        .sort
        .as_deref()
    {
        Some("name") => vec![api::ItemSortBy::SortName],
        _ => vec![api::ItemSortBy::ChannelOrder],
    };
    let result = db::Media::get_by_filter(
        &state
            .ctx
            .db,
        &db::MediaFilter {
            kind: Some(vec![db::MediaKind::TvChannel]),
            limit: q.limit,
            offset: q.offset,
            title_contains: q
                .search
                .filter(|s| !s.is_empty()),
            enabled: q.enabled,
            country_filter: q
                .country
                .filter(|s| !s.is_empty()),
            iptv_group_filter: q
                .group
                .filter(|s| !s.is_empty()),
            sort_by,
            sort_order: vec![api::SortOrder::Ascending],
            total_count: true,
            ..Default::default()
        },
    )
    .await?;

    let dtos: Vec<_> = result
        .records
        .into_iter()
        .map(|m| channel_to_editor_dto(&m))
        .collect();

    Ok(Json(serde_json::json!({
        "Items": dtos,
        "TotalRecordCount": result.total_count,
    })))
}

// --------------------------------------------------------------------------
// GET /remux/iptv/channels/countries  (distinct country codes for TvChannels)
// --------------------------------------------------------------------------

#[get("/remux/iptv/channels/countries")]
pub async fn remux_iptv_channel_countries(
    State(state): State<AppState>,
    _session: AdminSession,
) -> Result<impl IntoResponse> {
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT country FROM media \
         WHERE kind = 'tv_channel' AND country IS NOT NULL AND country != '' \
         ORDER BY country",
    )
    .fetch_all(
        &state
            .ctx
            .db,
    )
    .await?;
    Ok(Json(rows))
}

// --------------------------------------------------------------------------
// GET /remux/iptv/channels/groups  (distinct group values for TvChannels)
// --------------------------------------------------------------------------

#[get("/remux/iptv/channels/groups")]
pub async fn remux_iptv_channel_groups(
    State(state): State<AppState>,
    _session: AdminSession,
) -> Result<impl IntoResponse> {
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT json_extract(external_ids, '$.iptv_group') AS grp FROM media \
         WHERE kind = 'tv_channel' AND grp IS NOT NULL AND grp != '' \
         ORDER BY grp",
    )
    .fetch_all(
        &state
            .ctx
            .db,
    )
    .await?;
    Ok(Json(rows))
}

// --------------------------------------------------------------------------
// POST /remux/iptv/channels/bulk  (set enabled for all / search results)
// --------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct BulkChannelBody {
    pub enabled: bool,
    pub search: Option<String>,
}

#[post("/remux/iptv/channels/bulk")]
pub async fn remux_bulk_channels(
    State(state): State<AppState>,
    _session: AdminSession,
    Json(body): Json<BulkChannelBody>,
) -> Result<impl IntoResponse> {
    let enabled_val = body.enabled;
    if let Some(search) = body
        .search
        .filter(|s| !s.is_empty())
    {
        sqlx::query(
            "UPDATE media SET enabled = $1, updated_at = datetime('now')
             WHERE kind = 'tv_channel' AND (title LIKE $2 OR custom_name LIKE $2)",
        )
        .bind(enabled_val)
        .bind(format!("%{search}%"))
        .execute(
            &state
                .ctx
                .db,
        )
        .await?;
    } else {
        sqlx::query(
            "UPDATE media SET enabled = $1, updated_at = datetime('now') WHERE kind = 'tv_channel'",
        )
        .bind(enabled_val)
        .execute(&state.ctx.db)
        .await?;
    }
    Ok(StatusCode::NO_CONTENT)
}

// --------------------------------------------------------------------------
// PATCH /remux/iptv/channels/{id}
// --------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct PatchChannelBody {
    pub enabled: Option<bool>,
    pub sort_order: Option<i64>,
    pub custom_name: Option<String>,
    /// XMLTV channel id to take the guide from instead of the `tvg_id`.
    pub guide_id: Option<String>,
}

#[patch("/remux/iptv/channels/{id}")]
pub async fn remux_patch_channel(
    State(state): State<AppState>,
    _session: AdminSession,
    Path(id): Path<Uuid>,
    Json(body): Json<PatchChannelBody>,
) -> Result<impl IntoResponse> {
    // Build a targeted UPDATE — only touch what was provided.
    // An empty custom_name or guide_id clears it. We always update updated_at.
    sqlx::query(
        r#"
        UPDATE media SET
            enabled    = COALESCE($1, enabled),
            sort_order = COALESCE($2, sort_order),
            custom_name = CASE WHEN $3 IS NULL THEN custom_name ELSE NULLIF($3, '') END,
            guide_id   = CASE WHEN $4 IS NULL THEN guide_id ELSE NULLIF(trim($4), '') END,
            updated_at = datetime('now')
        WHERE id = $5 AND kind = 'tv_channel'
        "#,
    )
    .bind(body.enabled)
    .bind(body.sort_order)
    .bind(body.custom_name)
    .bind(body.guide_id)
    .bind(id)
    .execute(
        &state
            .ctx
            .db,
    )
    .await?;

    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Serialize)]
pub struct EpgSourceDto {
    pub id: String,
    pub name: String,
    pub url: String,
}

fn epg_source_to_dto(source: &db::EpgSource) -> EpgSourceDto {
    EpgSourceDto {
        id: source
            .id
            .simple()
            .to_string(),
        name: source
            .name
            .clone(),
        url: source
            .url
            .clone(),
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct ChannelEditorDto {
    pub id: String,
    pub name: String,
    pub custom_name: Option<String>,
    pub guide_id: Option<String>,
    pub channel_number: Option<i64>,
    pub sort_order: Option<i64>,
    pub enabled: bool,
    pub logo: Option<String>,
    pub group: Option<String>,
    pub country: Option<String>,
}

fn channel_to_editor_dto(m: &db::Media) -> ChannelEditorDto {
    ChannelEditorDto {
        id: m
            .id
            .simple()
            .to_string(),
        name: m
            .title
            .clone(),
        custom_name: m
            .custom_name
            .clone(),
        guide_id: m
            .guide_id
            .clone(),
        channel_number: m.channel_number,
        sort_order: m.sort_order,
        enabled: m.enabled,
        logo: m
            .images
            .get_path(db::ImageKind::Primary)
            .map(str::to_owned),
        group: m
            .external_ids
            .iptv_group
            .clone(),
        country: m
            .country
            .clone(),
    }
}

#[cfg(test)]
mod tests {
    use http::header::HeaderValue;
    use remux_sdks::remux::{
        CollectionFilter, FilterGroup, FilterMatchMode, FilterRule, SetOp,
    };
    use uuid::Uuid;

    use crate::{
        db,
        integration_test::{AUTH_HEADER, auth_header_with_token, authenticated_server},
    };

    async fn insert_channel(
        db: &sqlx::SqlitePool,
        title: &str,
        number: i64,
    ) -> db::Media {
        let mut channel = db::Media {
            title: title.to_string(),
            kind: db::MediaKind::TvChannel,
            channel_number: Some(number),
            stream_info: Some(crate::stream::StreamInfo {
                descriptor: crate::stream::StreamDescriptor::http(
                    "https://example.com/live.m3u8",
                ),
                ..Default::default()
            }),
            ..Default::default()
        };
        channel
            .save(db)
            .await
            .unwrap();
        channel
    }

    async fn insert_favorite(
        db: &sqlx::SqlitePool,
        user_id: Uuid,
        media_id: Uuid,
        favorite: bool,
    ) {
        sqlx::query(
            "INSERT INTO user_media_state (user_id, media_id, favorite) \
             VALUES (?1, ?2, ?3)",
        )
        .bind(user_id)
        .bind(media_id)
        .bind(favorite)
        .execute(db)
        .await
        .unwrap();
    }

    fn names(body: &serde_json::Value) -> Vec<String> {
        body["Items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| {
                item["Name"]
                    .as_str()
                    .unwrap()
                    .to_string()
            })
            .collect()
    }

    /// Five channels in number order: the requesting user has favorited the
    /// first and third and cleared the fifth, another user favorited the second.
    #[tokio::test]
    async fn channel_routes_report_and_filter_favorites() {
        let (server, guard, token) = authenticated_server().await;
        let db = &guard
            .0
            .db;
        let auth = auth_header_with_token(&token);
        let get = |path: &str| {
            server
                .get(path)
                .add_header(
                    http::header::AUTHORIZATION,
                    HeaderValue::from_str(&auth).unwrap(),
                )
        };

        let user_id = db::User::get_by_username(db, "test")
            .await
            .unwrap()
            .unwrap()
            .id;
        let other_user = Uuid::new_v4();

        let first = insert_channel(db, "Test Channel A", 1).await;
        let second = insert_channel(db, "Test Channel B", 2).await;
        let third = insert_channel(db, "Test Channel C", 3).await;
        insert_channel(db, "Test Channel D", 4).await;
        let fifth = insert_channel(db, "Test Channel E", 5).await;
        insert_favorite(db, user_id, first.id, true).await;
        insert_favorite(db, user_id, third.id, true).await;
        insert_favorite(db, user_id, fifth.id, false).await;
        insert_favorite(db, other_user, second.id, true).await;

        // The list: every channel, each with this user's favorite flag.
        let all: serde_json::Value = get("/livetv/channels")
            .await
            .json();
        assert_eq!(all["TotalRecordCount"], 5);
        let flags: Vec<(String, bool)> = all["Items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| {
                (
                    item["Name"]
                        .as_str()
                        .unwrap()
                        .to_string(),
                    item["UserData"]["IsFavorite"]
                        .as_bool()
                        .unwrap(),
                )
            })
            .collect();
        assert_eq!(
            flags,
            vec![
                ("Test Channel A".to_string(), true),
                ("Test Channel B".to_string(), false),
                ("Test Channel C".to_string(), true),
                ("Test Channel D".to_string(), false),
                ("Test Channel E".to_string(), false),
            ]
        );

        // The single channel: true for this user's favorite, false for one
        // only another user has favorited.
        let one: serde_json::Value = get(&format!("/livetv/channels/{}", first.id))
            .await
            .json();
        assert_eq!(one["UserData"]["IsFavorite"], true);
        let two: serde_json::Value = get(&format!("/livetv/channels/{}", second.id))
            .await
            .json();
        assert_eq!(two["UserData"]["IsFavorite"], false);

        // Favorites only, paged: the count is of the favorites.
        let page: serde_json::Value =
            get("/livetv/channels?IsFavorite=true&StartIndex=0&Limit=1")
                .await
                .json();
        assert_eq!(page["TotalRecordCount"], 2);
        assert_eq!(names(&page), vec!["Test Channel A"]);
        let page: serde_json::Value =
            get("/livetv/channels?IsFavorite=true&StartIndex=1&Limit=1")
                .await
                .json();
        assert_eq!(page["TotalRecordCount"], 2);
        assert_eq!(page["StartIndex"], 1);
        assert_eq!(names(&page), vec!["Test Channel C"]);

        // The others, including untouched and cleared channels.
        let page: serde_json::Value =
            get("/livetv/channels?isFavorite=false&startIndex=1&limit=5")
                .await
                .json();
        assert_eq!(page["TotalRecordCount"], 3);
        assert_eq!(names(&page), vec!["Test Channel D", "Test Channel E"]);
        let others: serde_json::Value = get("/livetv/channels?IsFavorite=false")
            .await
            .json();
        assert_eq!(
            names(&others),
            vec!["Test Channel B", "Test Channel D", "Test Channel E"]
        );
    }

    fn flags(body: &serde_json::Value) -> Vec<(String, bool)> {
        body["Items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| {
                (
                    item["Name"]
                        .as_str()
                        .unwrap()
                        .to_string(),
                    item["UserData"]["IsFavorite"]
                        .as_bool()
                        .unwrap(),
                )
            })
            .collect()
    }

    /// The admin "test" has favorited the first channel, a regular user the
    /// second. `userId` picks whose flags are reported and filtered on, with
    /// the same rule as a single item (`GET /Items/{id}`).
    #[tokio::test]
    async fn channel_routes_answer_for_the_user_named_by_user_id() {
        let (server, guard, admin_token) = authenticated_server().await;
        let db = &guard
            .0
            .db;
        let get = |path: &str, token: &str| {
            server
                .get(path)
                .add_header(
                    http::header::AUTHORIZATION,
                    HeaderValue::from_str(&auth_header_with_token(token)).unwrap(),
                )
        };

        server
            .post("/users/new")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth_header_with_token(&admin_token)).unwrap(),
            )
            .json(&serde_json::json!({ "Name": "regular", "Password": "pw" }))
            .await;
        let login: serde_json::Value = server
            .post("/users/authenticatebyname")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_static(AUTH_HEADER),
            )
            .json(&serde_json::json!({ "Username": "regular", "Pw": "pw" }))
            .await
            .json();
        let user_token = login["AccessToken"]
            .as_str()
            .unwrap()
            .to_string();

        let admin_id = db::User::get_by_username(db, "test")
            .await
            .unwrap()
            .unwrap()
            .id;
        let user_id = db::User::get_by_username(db, "regular")
            .await
            .unwrap()
            .unwrap()
            .id;

        let first = insert_channel(db, "Test Channel A", 1).await;
        let second = insert_channel(db, "Test Channel B", 2).await;
        insert_channel(db, "Test Channel C", 3).await;
        insert_favorite(db, admin_id, first.id, true).await;
        insert_favorite(db, user_id, second.id, true).await;

        // Naming yourself is the same as naming no one.
        for (path, sep) in [
            ("/livetv/channels?IsFavorite=true".to_string(), '&'),
            (format!("/livetv/channels/{}", second.id), '?'),
        ] {
            let plain: serde_json::Value = get(&path, &user_token)
                .await
                .json();
            let named: serde_json::Value =
                get(&format!("{path}{sep}userId={user_id}"), &user_token)
                    .await
                    .json();
            assert_eq!(plain, named, "{path}");
        }

        // An admin naming another user gets that user's flags and favorites.
        let all: serde_json::Value =
            get(&format!("/livetv/channels?userId={user_id}"), &admin_token)
                .await
                .json();
        assert_eq!(
            flags(&all),
            vec![
                ("Test Channel A".to_string(), false),
                ("Test Channel B".to_string(), true),
                ("Test Channel C".to_string(), false),
            ]
        );
        let favorites: serde_json::Value = get(
            &format!("/livetv/channels?IsFavorite=true&userId={user_id}"),
            &admin_token,
        )
        .await
        .json();
        assert_eq!(favorites["TotalRecordCount"], 1);
        assert_eq!(names(&favorites), vec!["Test Channel B"]);
        let one: serde_json::Value = get(
            &format!("/livetv/channels/{}?userId={user_id}", first.id),
            &admin_token,
        )
        .await
        .json();
        assert_eq!(one["UserData"]["IsFavorite"], false);
        let two: serde_json::Value = get(
            &format!("/livetv/channels/{}?userId={user_id}", second.id),
            &admin_token,
        )
        .await
        .json();
        assert_eq!(two["UserData"]["IsFavorite"], true);

        // A regular user naming someone else is turned away as on `GET /Items/{id}`.
        let items = get(
            &format!("/items/{}?userId={admin_id}", first.id),
            &user_token,
        )
        .expect_failure()
        .await;
        assert_eq!(items.status_code(), http::StatusCode::FORBIDDEN);
        for path in [
            format!("/livetv/channels?userId={admin_id}"),
            format!("/livetv/channels?IsFavorite=true&userId={admin_id}"),
            format!("/livetv/channels/{}?userId={admin_id}", first.id),
        ] {
            let resp = get(&path, &user_token)
                .expect_failure()
                .await;
            assert_eq!(resp.status_code(), items.status_code(), "{path}");
        }
    }

    /// The channel list, a single channel and `/Items/{id}` follow the user's
    /// blocked and allowed tags and filter rules, like `/Items`, and a hidden
    /// channel doesn't play. A rating limit hides no channel: channels are
    /// unrated.
    #[tokio::test]
    async fn channel_routes_apply_the_users_policy() {
        let (server, guard, token) = authenticated_server().await;
        let db = &guard
            .0
            .db;
        let auth = auth_header_with_token(&token);
        let get = |path: String| {
            server
                .get(&path)
                .add_header(
                    http::header::AUTHORIZATION,
                    HeaderValue::from_str(&auth).unwrap(),
                )
        };

        let kids = insert_channel(db, "Kids", 1).await;
        let adult = insert_channel(db, "Adult", 2).await;
        let plain = insert_channel(db, "Plain", 3).await;
        for (channel, tag) in [(&kids, "kids"), (&adult, "adult")] {
            sqlx::query("INSERT INTO media_tags (media_id, tag) VALUES (?1, ?2)")
                .bind(channel.id)
                .bind(tag)
                .execute(db)
                .await
                .unwrap();
        }

        let set_policy = |change: fn(&mut crate::api::UserPolicy)| async move {
            let mut user = db::User::get_by_username(db, "test")
                .await
                .unwrap()
                .unwrap();
            let mut policy = crate::api::UserPolicy::default();
            change(&mut policy);
            user.policy = Some(sqlx::types::Json(policy));
            user.save(db)
                .await
                .unwrap();
        };
        let (get, ids) = (&get, [kids.id, adult.id, plain.id]);
        // The listed names, and which of the three channels open by id.
        let check = |listed: &'static [&'static str], opens: [bool; 3]| async move {
            let body: serde_json::Value = get("/livetv/channels".to_string())
                .await
                .json();
            assert_eq!(names(&body), listed);
            assert_eq!(body["TotalRecordCount"], listed.len());
            for (id, visible) in ids
                .into_iter()
                .zip(opens)
            {
                if visible {
                    for path in
                        [format!("/livetv/channels/{id}"), format!("/items/{id}")]
                    {
                        get(path)
                            .await
                            .assert_status_ok();
                    }
                } else {
                    for path in [
                        format!("/livetv/channels/{id}"),
                        format!("/items/{id}"),
                        format!("/items/{id}/playbackinfo"),
                    ] {
                        get(path)
                            .expect_failure()
                            .await
                            .assert_status(http::StatusCode::NOT_FOUND);
                    }
                }
            }
        };

        check(&["Kids", "Adult", "Plain"], [true, true, true]).await;

        set_policy(|p| p.blocked_tags = vec!["adult".to_string()]).await;
        check(&["Kids", "Plain"], [true, false, true]).await;

        set_policy(|p| p.allowed_tags = vec!["kids".to_string()]).await;
        check(&["Kids"], [true, false, false]).await;

        set_policy(|p| {
            p.filter_rules = Some(CollectionFilter {
                match_mode: FilterMatchMode::All,
                groups: vec![FilterGroup {
                    match_mode: FilterMatchMode::All,
                    rules: vec![FilterRule::Tag {
                        op: SetOp::IsNot,
                        values: vec!["adult".to_string()],
                    }],
                }],
            })
        })
        .await;
        check(&["Kids", "Plain"], [true, false, true]).await;

        set_policy(|p| p.max_parental_rating = Some(12)).await;
        check(&["Kids", "Adult", "Plain"], [true, true, true]).await;
    }

    /// A rating limit leaves channels alone: they are unrated, so a
    /// rating-limited user still lists, opens and plays them.
    #[tokio::test]
    async fn a_rating_limited_user_can_play_a_channel() {
        let (server, guard, token) = authenticated_server().await;
        let db = &guard
            .0
            .db;
        let auth = auth_header_with_token(&token);
        let mut channel = crate::integration_test::insert_test_source_of_kind(
            &guard.0,
            db::MediaKind::TvChannel,
        )
        .await;
        channel.enabled = true;
        channel
            .save(db)
            .await
            .unwrap();
        let mut user = db::User::get_by_username(db, "test")
            .await
            .unwrap()
            .unwrap();
        user.policy = Some(sqlx::types::Json(crate::api::UserPolicy {
            max_parental_rating: Some(12),
            ..Default::default()
        }));
        user.save(db)
            .await
            .unwrap();
        let header = HeaderValue::from_str(&auth).unwrap();

        let body: serde_json::Value = server
            .get("/livetv/channels")
            .add_header(http::header::AUTHORIZATION, header.clone())
            .await
            .json();
        assert_eq!(body["TotalRecordCount"], 1);
        server
            .post(&format!("/items/{}/playbackinfo", channel.id))
            .add_header(http::header::AUTHORIZATION, header.clone())
            .json(&serde_json::json!({ "MaxStreamingBitrate": 1_000_000 }))
            .await
            .assert_status_ok();
        server
            .get(&format!("/items/{}", channel.id))
            .add_header(http::header::AUTHORIZATION, header)
            .await
            .assert_status_ok();
    }

    /// The dashboard sends every field of the patch, `null` for the ones it
    /// doesn't change: toggling a channel must keep its custom name.
    #[tokio::test]
    async fn channel_patch_keeps_the_custom_name_it_was_not_given() {
        let (server, guard, token) = authenticated_server().await;
        let db = &guard
            .0
            .db;
        let auth = HeaderValue::from_str(&auth_header_with_token(&token)).unwrap();
        let channel = insert_channel(db, "Test Channel A", 1).await;
        let path = format!("/remux/iptv/channels/{}", channel.id);
        let custom_name = || async {
            sqlx::query_scalar::<_, Option<String>>(
                "SELECT custom_name FROM media WHERE id = ?",
            )
            .bind(channel.id)
            .fetch_one(db)
            .await
            .unwrap()
        };
        let patch = |body: serde_json::Value| {
            server
                .patch(&path)
                .add_header(http::header::AUTHORIZATION, auth.clone())
                .json(&body)
        };

        patch(serde_json::json!({ "custom_name": "My Channel" }))
            .await
            .assert_status(http::StatusCode::NO_CONTENT);
        assert_eq!(
            custom_name()
                .await
                .as_deref(),
            Some("My Channel")
        );

        patch(serde_json::json!({ "enabled": false, "sort_order": null, "custom_name": null }))
            .await
            .assert_status(http::StatusCode::NO_CONTENT);
        assert_eq!(
            custom_name()
                .await
                .as_deref(),
            Some("My Channel")
        );

        patch(serde_json::json!({ "sort_order": 3 }))
            .await
            .assert_status(http::StatusCode::NO_CONTENT);
        assert_eq!(
            custom_name()
                .await
                .as_deref(),
            Some("My Channel")
        );

        patch(serde_json::json!({ "custom_name": "" }))
            .await
            .assert_status(http::StatusCode::NO_CONTENT);
        assert_eq!(custom_name().await, None);
    }

    /// A channel's IPTV group is one of its tags: `Tags=` finds the channel
    /// by it, and the parental blocked/allowed tags see it, matched
    /// case-insensitively like stored tags.
    #[tokio::test]
    async fn a_channels_iptv_group_counts_as_a_tag() {
        let (server, guard, token) = authenticated_server().await;
        let db = &guard
            .0
            .db;
        let auth = auth_header_with_token(&token);
        let get = |path: &str| {
            server
                .get(path)
                .add_header(
                    http::header::AUTHORIZATION,
                    HeaderValue::from_str(&auth).unwrap(),
                )
        };
        for (number, group) in [(1, Some("News")), (2, Some("Adult")), (3, None)] {
            let mut channel =
                insert_channel(db, &format!("Channel {number}"), number).await;
            channel
                .external_ids
                .iptv_group = group.map(str::to_owned);
            channel
                .save(db)
                .await
                .unwrap();
        }

        let channels = |query: &'static str| {
            let request = get(&format!(
                "/Items?Recursive=true&IncludeItemTypes=TvChannel&SortBy=SortName{query}"
            ));
            async move {
                let body: serde_json::Value = request
                    .await
                    .json();
                names(&body)
            }
        };
        assert_eq!(channels("&Tags=news").await, vec!["Channel 1"]);

        let set_policy = |change: fn(&mut crate::api::UserPolicy)| async move {
            let mut user = db::User::get_by_username(db, "test")
                .await
                .unwrap()
                .unwrap();
            let mut policy = crate::api::UserPolicy::default();
            change(&mut policy);
            user.policy = Some(sqlx::types::Json(policy));
            user.save(db)
                .await
                .unwrap();
        };
        set_policy(|p| p.blocked_tags = vec!["adult".to_string()]).await;
        assert_eq!(channels("").await, vec!["Channel 1", "Channel 3"]);

        set_policy(|p| p.allowed_tags = vec!["News".to_string()]).await;
        assert_eq!(channels("").await, vec!["Channel 1"]);
    }

    /// The guide id is set, trimmed and cleared like the custom name, and a
    /// patch without it keeps it.
    #[tokio::test]
    async fn channel_patch_pins_and_clears_the_guide_id() {
        let (server, guard, token) = authenticated_server().await;
        let db = &guard
            .0
            .db;
        let auth = HeaderValue::from_str(&auth_header_with_token(&token)).unwrap();
        let channel = insert_channel(db, "Test Channel A", 1).await;
        let path = format!("/remux/iptv/channels/{}", channel.id);
        let guide_id = || async {
            sqlx::query_scalar::<_, Option<String>>(
                "SELECT guide_id FROM media WHERE id = ?",
            )
            .bind(channel.id)
            .fetch_one(db)
            .await
            .unwrap()
        };
        let patch = |body: serde_json::Value| {
            server
                .patch(&path)
                .add_header(http::header::AUTHORIZATION, auth.clone())
                .json(&body)
        };

        patch(serde_json::json!({ "guide_id": " cnn.us " }))
            .await
            .assert_status(http::StatusCode::NO_CONTENT);
        assert_eq!(
            guide_id()
                .await
                .as_deref(),
            Some("cnn.us")
        );

        patch(serde_json::json!({ "enabled": false, "custom_name": null, "guide_id": null }))
            .await
            .assert_status(http::StatusCode::NO_CONTENT);
        assert_eq!(
            guide_id()
                .await
                .as_deref(),
            Some("cnn.us")
        );

        patch(serde_json::json!({ "guide_id": "" }))
            .await
            .assert_status(http::StatusCode::NO_CONTENT);
        assert_eq!(guide_id().await, None);
    }
}

#[cfg(test)]
mod dispatcharr_tests {
    use super::*;

    const ID: Uuid = Uuid::from_u128(7);

    /// Dispatcharr's playlist for a recording with `n` segments so far.
    fn upstream(n: usize) -> String {
        let mut p = String::from(
            "#EXTM3U\n#EXT-X-VERSION:6\n#EXT-X-TARGETDURATION:5\n#EXT-X-MEDIA-SEQUENCE:0\n\
             #EXT-X-INDEPENDENT-SEGMENTS\n#EXT-X-DISCONTINUITY\n",
        );
        for i in 0..n {
            p.push_str(&format!(
                "#EXTINF:4.000000,\nhttp://d:9191/api/channels/recordings/12/hls/seg_{i:05}.ts\n"
            ));
        }
        p
    }

    /// A recording that has been running far longer than what it has produced,
    /// so there is no lead to add.
    fn grow(scheduled_secs: f64) -> Option<Growth> {
        Some(Growth {
            scheduled_secs,
            elapsed_secs: 1e9,
        })
    }

    fn segment_uris(playlist: &str) -> Vec<&str> {
        playlist
            .lines()
            .filter(|l| !l.starts_with('#') && !l.is_empty())
            .collect()
    }

    fn total_secs(playlist: &str) -> f64 {
        playlist
            .lines()
            .filter_map(|l| l.strip_prefix("#EXTINF:"))
            .filter_map(|l| {
                l.trim_end_matches(',')
                    .parse::<f64>()
                    .ok()
            })
            .sum()
    }

    #[test]
    fn segment_names_are_confined_to_the_recordings_hls_directory() {
        for raw in [
            // `Path` has already decoded these, so this is what a handler sees.
            "../../../api/core/settings/",
            "..%2Fsettings",
            "a/b.ts",
            "seg_00001.ts?x=1",
            ".env",
            "",
            &"a".repeat(129),
        ] {
            assert!(
                raw.parse::<SegmentName>()
                    .is_err(),
                "{raw:?} must not parse as a segment name"
            );
        }
        // What the handler builds from a name that does parse must stay under
        // the recording's own HLS directory once `Url` resolves it.
        let seg: SegmentName = "seg_00001.ts"
            .parse()
            .unwrap();
        let url = format!("http://d:9191/api/channels/recordings/12/hls/{seg}");
        assert_eq!(
            url::Url::parse(&url)
                .unwrap()
                .path(),
            "/api/channels/recordings/12/hls/seg_00001.ts"
        );
    }

    #[test]
    fn rejected_segments_are_dropped_with_everything_that_described_them() {
        let dir = "http://d:9191/api/channels/recordings/12/hls";
        let upstream = format!(
            "#EXTM3U\n#EXT-X-TARGETDURATION:4\n\
             #EXTINF:4.000000,\n{dir}/seg_00000.ts\n\
             #EXTINF:4.000000,\n{dir}/..\n\
             #EXTINF:4.000000,\n#EXT-X-BYTERANGE:1000@0\n{dir}/.env\n\
             #EXTINF:junk,\n{dir}/.hidden\n\
             #EXTINF:4.000000,\n{dir}/seg_00001.ts?token=abc\n"
        );
        // 8 s of real segments against 16 s scheduled leaves two to pad; a
        // rejected entry leaking a duration would change that.
        let p = recording_vod_playlist(&upstream, ID, grow(16.0));
        assert_eq!(
            segment_uris(&p),
            (0..4)
                .map(|i| format!("/livetv/liverecordings/{ID}/hls/seg_{i:05}.ts"))
                .collect::<Vec<_>>(),
            "two kept, query string dropped, two padded"
        );
        assert_eq!(
            p.lines()
                .filter(|l| l.starts_with("#EXTINF"))
                .count(),
            4
        );
        for gone in ["BYTERANGE", "junk", "token"] {
            assert!(!p.contains(gone), "{gone} must not survive:\n{p}");
        }
    }

    #[test]
    fn a_recording_url_stays_on_its_dispatcharr_instance() {
        let base = "http://d:9191";
        for (file_url, expected) in [
            (
                "/api/channels/recordings/12/hls/index.m3u8",
                Some("http://d:9191/api/channels/recordings/12/hls/index.m3u8"),
            ),
            ("http://d:9191/x.mp4", Some("http://d:9191/x.mp4")),
            ("http://evil/x.mp4", None),
            ("//evil/x.mp4", None),
            ("@evil/x.mp4", None),
            ("http://d:9192/x.mp4", None),
            ("", None),
        ] {
            assert_eq!(
                recording_url(base, file_url).as_deref(),
                expected,
                "{file_url:?}"
            );
        }
        // An instance served under a path prefix keeps to it.
        assert_eq!(
            recording_url("http://d/dispatcharr", "/api/x").as_deref(),
            Some("http://d/dispatcharr/api/x")
        );
        assert_eq!(recording_url("http://d/dispatcharr", "/../other"), None);
    }

    #[test]
    fn snapshot_is_a_finite_vod_routed_through_remux() {
        let live = format!(
            "{}#EXT-X-PLAYLIST-TYPE:EVENT\n#EXT-X-ENDLIST\n",
            upstream(3)
        );
        let p = recording_vod_playlist(&live, ID, None);
        assert!(p.starts_with("#EXTM3U\n#EXT-X-PLAYLIST-TYPE:VOD\n"));
        assert!(
            p.trim_end()
                .ends_with("#EXT-X-ENDLIST")
        );
        assert_eq!(
            p.matches("#EXT-X-PLAYLIST-TYPE")
                .count(),
            1
        );
        assert_eq!(
            p.matches("#EXT-X-ENDLIST")
                .count(),
            1
        );
        assert_eq!(
            segment_uris(&p),
            (0..3)
                .map(|i| format!("/livetv/liverecordings/{ID}/hls/seg_{i:05}.ts"))
                .collect::<Vec<_>>()
        );
        // Dispatcharr's own tags survive.
        assert!(p.contains("#EXT-X-DISCONTINUITY"));
        assert!(!p.contains("dispatcharr") && !p.contains("9191"));
    }

    #[test]
    fn pads_to_the_scheduled_length_continuing_the_numbering() {
        let p = recording_vod_playlist(&upstream(3), ID, grow(30.0));
        let uris = segment_uris(&p);
        assert_eq!(
            uris.last()
                .copied(),
            Some(format!("/livetv/liverecordings/{ID}/hls/seg_00007.ts").as_str())
        );
        assert_eq!(uris.len(), 8, "3 real + ceil(18 / 4) padded");
        assert!((total_secs(&p) - 30.0).abs() < 1e-3, "{}", total_secs(&p));
        // Every entry stays within the target duration the header promises.
        assert!(
            p.lines()
                .filter_map(|l| l.strip_prefix("#EXTINF:"))
                .all(|l| l
                    .trim_end_matches(',')
                    .parse::<f64>()
                    .unwrap()
                    <= 5.0)
        );
    }

    #[test]
    fn padded_length_follows_the_schedule_and_the_recordings_lead() {
        // (segments so far, scheduled secs, elapsed secs, expected total secs)
        for (segments, scheduled, elapsed, total) in [
            // 20 s of content only 2 s in: 18 s ahead, so it ends 18 s late.
            (5, 30.0, 2.0, 48.0),
            // Behind the clock: no lead to add.
            (5, 30.0, 100.0, 30.0),
            // Already long enough, or within the 0.5 s slack.
            (3, 12.2, 1e9, 12.0),
            (3, 5.0, 1e9, 12.0),
            // Nothing written yet: TARGETDURATION (5 s) per segment.
            (0, 12.0, 1e9, 12.0),
        ] {
            let growth = Growth {
                scheduled_secs: scheduled,
                elapsed_secs: elapsed,
            };
            let p = recording_vod_playlist(&upstream(segments), ID, Some(growth));
            assert!(
                (total_secs(&p) - total).abs() < 1e-3,
                "{segments} segments, {scheduled}s scheduled, {elapsed}s elapsed: {}",
                total_secs(&p)
            );
        }
    }

    #[test]
    fn a_bogus_schedule_cannot_build_an_unbounded_playlist() {
        let p = recording_vod_playlist(&upstream(1), ID, grow(1e12));
        assert_eq!(segment_uris(&p).len() as u64, 1 + MAX_PADDED_SEGMENTS);
    }

    #[test]
    fn an_unrecognised_segment_name_is_left_as_a_snapshot() {
        let odd =
            "#EXTM3U\n#EXT-X-TARGETDURATION:5\n#EXTINF:4.0,\nhttp://d/hls/chunk.ts\n";
        let p = recording_vod_playlist(odd, ID, grow(60.0));
        assert_eq!(segment_uris(&p).len(), 1);
        assert!(
            p.trim_end()
                .ends_with("#EXT-X-ENDLIST")
        );
    }

    // -- waiting for a segment ----------------------------------------

    use std::time::{Duration as StdDuration, Instant};

    const POLL: StdDuration = StdDuration::from_millis(20);

    #[tokio::test]
    async fn returns_at_once_when_the_segment_exists() {
        let server = httpmock::MockServer::start();
        let head = server.mock(|when, then| {
            when.method(httpmock::Method::HEAD)
                .path("/seg_00001.ts")
                .header("X-API-Key", "k");
            then.status(200);
        });
        let started = Instant::now();
        wait_for_segment(
            &server.url("/seg_00001.ts"),
            "k",
            StdDuration::from_secs(10),
            POLL,
            || async { true },
        )
        .await;
        assert!(started.elapsed() < StdDuration::from_secs(2));
        head.assert_hits(1);
    }

    #[tokio::test]
    async fn keeps_polling_until_the_segment_appears() {
        let server = httpmock::MockServer::start();
        let mut missing = server.mock(|when, then| {
            when.method(httpmock::Method::HEAD)
                .path("/seg_00009.ts");
            then.status(404);
        });
        let url = server.url("/seg_00009.ts");
        let waiter = tokio::spawn(async move {
            let started = Instant::now();
            wait_for_segment(&url, "k", StdDuration::from_secs(10), POLL, || async {
                true
            })
            .await;
            started.elapsed()
        });
        tokio::time::sleep(StdDuration::from_millis(300)).await;
        missing.delete();
        server.mock(|when, then| {
            when.method(httpmock::Method::HEAD)
                .path("/seg_00009.ts");
            then.status(200);
        });
        let waited = waiter
            .await
            .unwrap();
        assert!(waited >= StdDuration::from_millis(250), "{waited:?}");
        assert!(waited < StdDuration::from_secs(5), "{waited:?}");
    }

    #[tokio::test]
    async fn gives_up_after_the_wait_limit() {
        let server = httpmock::MockServer::start();
        server.mock(|when, then| {
            when.method(httpmock::Method::HEAD)
                .path("/seg_00042.ts");
            then.status(404);
        });
        let started = Instant::now();
        wait_for_segment(
            &server.url("/seg_00042.ts"),
            "k",
            StdDuration::from_millis(300),
            POLL,
            || async { true },
        )
        .await;
        let waited = started.elapsed();
        assert!(waited >= StdDuration::from_millis(300), "{waited:?}");
        assert!(waited < StdDuration::from_secs(3), "{waited:?}");
    }

    #[tokio::test]
    async fn stops_waiting_once_the_recording_is_no_longer_running() {
        let server = httpmock::MockServer::start();
        server.mock(|when, then| {
            when.method(httpmock::Method::HEAD)
                .path("/seg_00042.ts");
            then.status(404);
        });
        let started = Instant::now();
        wait_for_segment(
            &server.url("/seg_00042.ts"),
            "k",
            StdDuration::from_secs(30),
            POLL,
            || async { false },
        )
        .await;
        assert!(started.elapsed() < StdDuration::from_secs(3));
    }
}
