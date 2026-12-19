use crate::config::StreamSection;

#[derive(Debug, Clone)]
pub struct Route {
    pub room_id: String,
    pub template: Option<std::path::PathBuf>,
}

#[derive(Debug, Clone)]
pub struct Router {
    streams: Vec<StreamSection>,
    default_room: Option<String>,
}

impl Router {
    pub fn new(streams: Vec<StreamSection>, default_room: Option<String>) -> Self {
        Self { streams, default_room }
    }

    pub fn routes_for(&self, app_id: i64) -> Vec<Route> {
        let mut routes = Vec::new();
        // A matching stream owns the app, even if it lists no rooms: never fall back.
        let mut matched = false;
        for stream in &self.streams {
            if stream.apps.contains(&app_id) {
                matched = true;
                for room in &stream.rooms {
                    routes.push(Route {
                        room_id: room.clone(),
                        template: stream.template_path.clone(),
                    });
                }
            }
        }
        if !matched {
            if let Some(room) = &self.default_room {
                routes.push(Route {
                    room_id: room.clone(),
                    template: None,
                });
            }
        }
        // dedupe
        let mut uniq = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for r in routes {
            let key = (r.room_id.clone(), r.template.clone());
            if seen.insert(key) {
                uniq.push(r);
            }
        }
        uniq
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stream(apps: &[i64], rooms: &[&str]) -> StreamSection {
        StreamSection {
            name: None,
            apps: apps.to_vec(),
            rooms: rooms.iter().map(|r| r.to_string()).collect(),
            template_path: None,
        }
    }

    fn rooms(routes: Vec<Route>) -> Vec<String> {
        routes.into_iter().map(|r| r.room_id).collect()
    }

    #[test]
    fn matching_stream_fans_out_without_default_room() {
        let router = Router::new(vec![stream(&[1], &["!a:x", "!b:x"])], Some("!default:x".into()));
        assert_eq!(rooms(router.routes_for(1)), ["!a:x", "!b:x"]);
    }

    #[test]
    fn unmatched_app_falls_back_to_default_room() {
        let router = Router::new(vec![stream(&[1], &["!a:x"])], Some("!default:x".into()));
        assert_eq!(rooms(router.routes_for(2)), ["!default:x"]);
    }

    #[test]
    fn matched_stream_without_rooms_never_falls_back() {
        let router = Router::new(vec![stream(&[1], &[])], Some("!default:x".into()));
        assert!(router.routes_for(1).is_empty());
    }

    #[test]
    fn duplicate_routes_are_removed() {
        let router = Router::new(vec![stream(&[1], &["!a:x"]), stream(&[1], &["!a:x"])], None);
        assert_eq!(rooms(router.routes_for(1)), ["!a:x"]);
    }
}
