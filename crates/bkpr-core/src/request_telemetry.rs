//! Bounded timings for decoded native requests and their contention points.

use crate::resource_telemetry::{self, Measurements};
use bkpr_protocol::{
    AgentRequest, NotificationRequest, Operation, PaneRequest, PushRequest,
    channels::ChannelRequest, display::DisplayAction, roles::RoleRequest,
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Instant,
};

macro_rules! operation_labels {
    ($(fn $classify:ident($request:ty) {
        $($kind:ident: $pattern:pat => $label:literal,)*
        ;
        $($wrapper:pat => $wrapped:expr,)*
    })*) => {
        #[derive(Clone, Copy)]
        enum RequestKind {
            $($($kind,)*)*
        }

        impl RequestKind {
            const LABELS: &[&str] = &[$($($label,)*)*];

            $(
                fn $classify(request: &$request) -> Self {
                    match request {
                        $($pattern => Self::$kind,)*
                        $($wrapper => $wrapped,)*
                    }
                }
            )*
        }
    };
}

operation_labels! {
    fn operation(Operation) {
        OperationDaemonInfo: Operation::DaemonInfo => "native.daemon_info",
        OperationSessionOpen: Operation::SessionOpen { .. } => "native.session_open",
        OperationDaemonShutdown: Operation::DaemonShutdown { .. } => "native.daemon_shutdown",
        OperationSessionInfo: Operation::SessionInfo => "native.session_info",
        OperationClientRegister: Operation::ClientRegister { .. } => "native.client_register",
        OperationClientActivate: Operation::ClientActivate { .. } => "native.client_activate",
        OperationClientDetach: Operation::ClientDetach => "native.client_detach",
        OperationInspect: Operation::Inspect => "native.inspect",
        OperationControlInspect: Operation::ControlInspect { .. } => "native.control_inspect",
        OperationControlPaneRead: Operation::ControlPaneRead { .. } => "native.control_pane_read",
        OperationCiRefresh: Operation::CiRefresh { .. } => "native.ci_refresh",
        OperationUsage: Operation::Usage { .. } => "native.usage",
        OperationHarnessUsage: Operation::HarnessUsage { .. } => "native.harness_usage",
        OperationContext: Operation::Context { .. } => "native.context",
        OperationRecoveryList: Operation::RecoveryList => "native.recovery_list",
        OperationPaneResume: Operation::PaneResume { .. } => "native.pane_resume",
        OperationHarnessBegin: Operation::HarnessBegin { .. } => "native.harness_begin",
        OperationHarnessEvent: Operation::HarnessEvent { .. } => "native.harness_event",
        OperationHarnessContext: Operation::HarnessContext { .. } => "native.harness_context",
        OperationWorkspaceCreate: Operation::WorkspaceCreate { .. } => "native.workspace_create",
        OperationWorkspaceRename: Operation::WorkspaceRename { .. } => "native.workspace_rename",
        OperationWorkspaceClose: Operation::WorkspaceClose { .. } => "native.workspace_close",
        OperationChatOpen: Operation::ChatOpen { .. } => "native.chat_open",
        OperationWindowCreate: Operation::WindowCreate { .. } => "native.window_create",
        OperationWindowRename: Operation::WindowRename { .. } => "native.window_rename",
        OperationWindowClose: Operation::WindowClose { .. } => "native.window_close",
        OperationPaneSpawn: Operation::PaneSpawn { .. } => "native.pane_spawn",
        OperationPaneReopen: Operation::PaneReopen { .. } => "native.pane_reopen",
        OperationPaneTerminate: Operation::PaneTerminate { .. } => "native.pane_terminate",
        OperationPaneForget: Operation::PaneForget { .. } => "native.pane_forget",
        OperationPaneRename: Operation::PaneRename { .. } => "native.pane_rename",
        OperationLayoutUpdate: Operation::LayoutUpdate { .. } => "native.layout_update",
        OperationGraphicalAttach: Operation::GraphicalAttach { .. } => "native.graphical_attach",
        OperationGraphicalLaunch: Operation::GraphicalLaunch { .. } => "native.graphical_launch",
        OperationPaneGuiLaunch: Operation::PaneGuiLaunch { .. } => "native.pane_gui_launch",
        OperationWait: Operation::Wait { .. } => "native.wait",
        OperationShutdown: Operation::Shutdown => "native.shutdown",
        ;
        Operation::Client { request, .. } => Self::operation(request),
        Operation::Agent { request, .. } => Self::agent(request),
        Operation::Pane { request, .. } => Self::pane(request),
        Operation::Channels { request } => Self::channel(request),
        Operation::Roles { request } => Self::role(request),
        Operation::Display { request } => Self::display(&request.action),
        Operation::Notifications { request } => Self::notification(request),
    }

    fn agent(AgentRequest) {
        AgentRequestWhoami: AgentRequest::Whoami { .. } => "agent.whoami",
        AgentRequestSetTitle: AgentRequest::SetTitle { .. } => "agent.set_title",
        AgentRequestDiscoverAgents: AgentRequest::DiscoverAgents { .. } => "agent.discover_agents",
        AgentRequestReceiverRegister: AgentRequest::ReceiverRegister { .. } => "agent.receiver_register",
        AgentRequestReceiverSubscribe: AgentRequest::ReceiverSubscribe { .. } => "agent.receiver_subscribe",
        AgentRequestWakeValidate: AgentRequest::WakeValidate { .. } => "agent.wake_validate",
        AgentRequestWakeOutcome: AgentRequest::WakeOutcome { .. } => "agent.wake_outcome",
        AgentRequestChannelWake: AgentRequest::ChannelWake { .. } => "agent.channel_wake",
        AgentRequestChannelRead: AgentRequest::ChannelRead { .. } => "agent.channel_read",
        AgentRequestChannelDirectPost: AgentRequest::ChannelDirectPost { .. } => "agent.channel_direct_post",
        AgentRequestChannelAck: AgentRequest::ChannelAck { .. } => "agent.channel_ack",
        AgentRequestRoleRequest: AgentRequest::RoleRequest { .. } => "agent.role_request",
        AgentRequestRoleRelease: AgentRequest::RoleRelease { .. } => "agent.role_release",
        AgentRequestRoleStatus: AgentRequest::RoleStatus { .. } => "agent.role_status",
        ;
        AgentRequest::Control { request, .. } => Self::operation(request),
        AgentRequest::Channels { request } => Self::channel(request),
        AgentRequest::Display { request } => Self::display(&request.action),
    }

    fn pane(PaneRequest) {
        PaneRequestInspect: PaneRequest::Inspect => "pane.inspect",
        PaneRequestAttach: PaneRequest::Attach { .. } => "pane.attach",
        PaneRequestAttachDeferred: PaneRequest::AttachDeferred { .. } => "pane.attach_deferred",
        PaneRequestUpdate: PaneRequest::Update { .. } => "pane.update",
        PaneRequestActivate: PaneRequest::Activate { .. } => "pane.activate",
        PaneRequestDetach: PaneRequest::Detach { .. } => "pane.detach",
        PaneRequestPoll: PaneRequest::Poll { .. } => "pane.poll",
        PaneRequestPin: PaneRequest::Pin { .. } => "pane.pin",
        PaneRequestInput: PaneRequest::Input { .. } => "pane.input",
        PaneRequestPaste: PaneRequest::Paste { .. } => "pane.paste",
        PaneRequestPasteContents: PaneRequest::PasteContents { .. } => "pane.paste_contents",
        PaneRequestKey: PaneRequest::Key { .. } => "pane.key",
        PaneRequestMouse: PaneRequest::Mouse { .. } => "pane.mouse",
        PaneRequestFocus: PaneRequest::Focus { .. } => "pane.focus",
        PaneRequestScroll: PaneRequest::Scroll { .. } => "pane.scroll",
        PaneRequestSelect: PaneRequest::Select { .. } => "pane.select",
        PaneRequestCopySelection: PaneRequest::CopySelection { .. } => "pane.copy_selection",
        PaneRequestSearch: PaneRequest::Search { .. } => "pane.search",
        PaneRequestClipboard: PaneRequest::Clipboard { .. } => "pane.clipboard",
        PaneRequestColors: PaneRequest::Colors { .. } => "pane.colors",
        PaneRequestTerminate: PaneRequest::Terminate { .. } => "pane.terminate",
        PaneRequestShutdown: PaneRequest::Shutdown => "pane.shutdown",
        ;
    }

    fn channel(ChannelRequest) {
        ChannelRequestList: ChannelRequest::List { .. } => "channel.list",
        ChannelRequestListArchivedWorkspaces: ChannelRequest::ListArchivedWorkspaces { .. } => "channel.list_archived_workspaces",
        ChannelRequestListMembers: ChannelRequest::ListMembers { .. } => "channel.list_members",
        ChannelRequestListExplicitMembers: ChannelRequest::ListExplicitMembers { .. } => "channel.list_explicit_members",
        ChannelRequestCreate: ChannelRequest::Create { .. } => "channel.create",
        ChannelRequestSetSettings: ChannelRequest::SetSettings { .. } => "channel.set_settings",
        ChannelRequestSetMembership: ChannelRequest::SetMembership { .. } => "channel.set_membership",
        ChannelRequestPost: ChannelRequest::Post { .. } => "channel.post",
        ChannelRequestHistory: ChannelRequest::History { .. } => "channel.history",
        ChannelRequestRead: ChannelRequest::Read { .. } => "channel.read",
        ChannelRequestMarkRead: ChannelRequest::MarkRead { .. } => "channel.mark_read",
        ChannelRequestSubscribe: ChannelRequest::Subscribe { .. } => "channel.subscribe",
        ChannelRequestUploadAttachment: ChannelRequest::UploadAttachment { .. } => "channel.upload_attachment",
        ChannelRequestGetAttachment: ChannelRequest::GetAttachment { .. } => "channel.get_attachment",
        ChannelRequestCatalogSnapshot: ChannelRequest::CatalogSnapshot { .. } => "channel.catalog_snapshot",
        ChannelRequestCatalogSubscribe: ChannelRequest::CatalogSubscribe { .. } => "channel.catalog_subscribe",
        ChannelRequestUserRoster: ChannelRequest::UserRoster { .. } => "channel.user_roster",
        ChannelRequestPostUser: ChannelRequest::PostUser { .. } => "channel.post_user",
        ChannelRequestInviteUser: ChannelRequest::InviteUser { .. } => "channel.invite_user",
        ChannelRequestBeginFile: ChannelRequest::BeginFile { .. } => "channel.begin_file",
        ChannelRequestFileStatus: ChannelRequest::FileStatus { .. } => "channel.file_status",
        ChannelRequestReadFile: ChannelRequest::ReadFile { .. } => "channel.read_file",
        ChannelRequestPostUserWithCoordinator: ChannelRequest::PostUserWithCoordinator { .. } => "channel.post_user_with_coordinator",
        ChannelRequestResolveAttachment: ChannelRequest::ResolveAttachment { .. } => "channel.resolve_attachment",
        ChannelRequestGetAttachmentThumbnail: ChannelRequest::GetAttachmentThumbnail { .. } => "channel.get_attachment_thumbnail",
        ;
    }

    fn role(RoleRequest) {
        RoleRequestActivity: RoleRequest::Activity { .. } => "role.activity",
        RoleRequestSnapshot: RoleRequest::Snapshot { .. } => "role.snapshot",
        RoleRequestDecide: RoleRequest::Decide { .. } => "role.decide",
        RoleRequestSet: RoleRequest::Set { .. } => "role.set",
        ;
    }

    fn display(DisplayAction) {
        DisplayActionOpen: DisplayAction::Open { .. } => "display.open",
        DisplayActionInspect: DisplayAction::Inspect { .. } => "display.inspect",
        DisplayActionGrant: DisplayAction::Grant { .. } => "display.grant",
        DisplayActionRevoke: DisplayAction::Revoke { .. } => "display.revoke",
        DisplayActionTakeover: DisplayAction::Takeover { .. } => "display.takeover",
        DisplayActionFocus: DisplayAction::Focus { .. } => "display.focus",
        DisplayActionModifiedFocus: DisplayAction::ModifiedFocus { .. } => "display.modified_focus",
        DisplayActionInput: DisplayAction::Input { .. } => "display.input",
        DisplayActionRelease: DisplayAction::Release { .. } => "display.release",
        DisplayActionViewport: DisplayAction::Viewport { .. } => "display.viewport",
        ;
    }

    fn notification(NotificationRequest) {
        NotificationRequestInspect: NotificationRequest::Inspect { .. } => "notification.inspect",
        NotificationRequestSubscribe: NotificationRequest::Subscribe { .. } => "notification.subscribe",
        NotificationRequestPolicyGet: NotificationRequest::PolicyGet { .. } => "notification.policy_get",
        NotificationRequestPolicySet: NotificationRequest::PolicySet { .. } => "notification.policy_set",
        NotificationRequestHealth: NotificationRequest::Health { .. } => "notification.health",
        ;
        NotificationRequest::Push { request } => Self::push(request),
    }

    fn push(PushRequest) {
        PushRequestPublicKey: PushRequest::PublicKey { .. } => "push.public_key",
        PushRequestList: PushRequest::List { .. } => "push.list",
        PushRequestEnroll: PushRequest::Enroll { .. } => "push.enroll",
        PushRequestConfirm: PushRequest::Confirm { .. } => "push.confirm",
        PushRequestRevoke: PushRequest::Revoke { .. } => "push.revoke",
        PushRequestTest: PushRequest::Test { .. } => "push.test",
        PushRequestDiagnostics: PushRequest::Diagnostics { .. } => "push.diagnostics",
        PushRequestUpdate: PushRequest::Update { .. } => "push.update",
        ;
    }
}

/// Contention points measured on the native transport and channel storage paths.
#[derive(Clone, Copy)]
pub(crate) enum WaitKind {
    DecodePermit,
    ResponsePermit,
    ChannelAdmissionMutex,
    ChannelStoreMutex,
    ChannelAdmissionPermit,
    ChannelStoreCheckout,
}

impl WaitKind {
    const LABELS: &[&str] = &[
        "transport.decode_permit",
        "transport.response_permit",
        "channel.admission_mutex",
        "channel.store_mutex",
        "channel.admission_permit",
        "channel.store_checkout",
    ];
}

pub(crate) struct RequestCounters {
    requests: [Timing; RequestKind::LABELS.len()],
    waits: [Timing; WaitKind::LABELS.len()],
}

impl Default for RequestCounters {
    fn default() -> Self {
        Self {
            requests: [const { Timing::new() }; RequestKind::LABELS.len()],
            waits: [const { Timing::new() }; WaitKind::LABELS.len()],
        }
    }
}

struct Timing {
    count: AtomicU64,
    elapsed_us: AtomicU64,
}

impl Timing {
    const fn new() -> Self {
        Self {
            count: AtomicU64::new(0),
            elapsed_us: AtomicU64::new(0),
        }
    }

    fn snapshot(&self, name: &'static str) -> TimingSnapshot {
        TimingSnapshot {
            name,
            count: self.count.load(Relaxed),
            elapsed_us: self.elapsed_us.load(Relaxed),
        }
    }
}

/// Completed timings for one bounded operation or contention label.
#[derive(Clone, Copy)]
pub struct TimingSnapshot {
    /// Static name selected by the operation type or acquisition site.
    pub name: &'static str,
    /// Number of completed timings.
    pub count: u64,
    /// Sum of elapsed wall time in microseconds.
    pub elapsed_us: u64,
}

impl RequestCounters {
    pub(crate) fn operations(&self) -> impl Iterator<Item = TimingSnapshot> + '_ {
        RequestKind::LABELS
            .iter()
            .zip(&self.requests)
            .map(|(name, timing)| timing.snapshot(name))
    }

    pub(crate) fn waits(&self) -> impl Iterator<Item = TimingSnapshot> + '_ {
        WaitKind::LABELS
            .iter()
            .zip(&self.waits)
            .map(|(name, timing)| timing.snapshot(name))
    }
}

enum Timed {
    Request(RequestKind),
    Wait(WaitKind),
}

#[must_use]
pub(crate) struct Timer {
    started: Instant,
    measurements: Arc<Measurements>,
    timed: Timed,
}

impl Timer {
    pub(crate) fn post_trace(
        &self,
        traceparent: Option<bkpr_protocol::wire::Traceparent>,
    ) -> Option<crate::channel_tracing::PostScope> {
        let Timed::Request(kind) = self.timed else {
            return None;
        };
        match kind {
            RequestKind::ChannelRequestPost
            | RequestKind::ChannelRequestPostUser
            | RequestKind::ChannelRequestPostUserWithCoordinator
            | RequestKind::AgentRequestChannelDirectPost => {
                Some(crate::channel_tracing::PostScope::admit(
                    self.measurements.clone(),
                    RequestKind::LABELS[kind as usize],
                    traceparent,
                ))
            }
            _ => None,
        }
    }
}

impl Drop for Timer {
    fn drop(&mut self) {
        let elapsed_us = self
            .started
            .elapsed()
            .as_micros()
            .try_into()
            .unwrap_or(u64::MAX);
        let counters = &self.measurements.requests;
        let timing = match self.timed {
            Timed::Request(kind) => &counters.requests[kind as usize],
            Timed::Wait(kind) => &counters.waits[kind as usize],
        };
        timing.elapsed_us.fetch_add(elapsed_us, Relaxed);
        timing.count.fetch_add(1, Relaxed);
    }
}

pub(crate) fn request(operation: &Operation) -> Option<Timer> {
    Some(Timer {
        measurements: resource_telemetry::active()?,
        timed: Timed::Request(RequestKind::operation(operation)),
        started: Instant::now(),
    })
}

pub(crate) fn wait(kind: WaitKind) -> Option<Timer> {
    Some(Timer {
        measurements: resource_telemetry::active()?,
        timed: Timed::Wait(kind),
        started: Instant::now(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finishing_a_request_cannot_write_into_the_next_counter_set() {
        let previous = Arc::new(Measurements::default());
        let pending = Timer {
            measurements: previous.clone(),
            timed: Timed::Request(RequestKind::operation(&Operation::Inspect)),
            started: Instant::now(),
        };
        let next = Measurements::default();
        drop(pending);
        assert_eq!(
            previous.operation_timings().map(|t| t.count).sum::<u64>(),
            1
        );
        assert!(next.operation_timings().all(|t| t.count == 0));
    }
}
