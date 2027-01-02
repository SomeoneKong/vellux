//! Records prompts and queued input in delivery order after their submit hooks run.
//! A failed write must not discard unrelated input from a drained batch.

use crate::context::world_state::DeferredWorldState;
use crate::context::world_state::WorldState;
use crate::hook_runtime::inspect_pending_input;
use crate::hook_runtime::record_additional_contexts;
use crate::session::InputOrigin;
use crate::session::InputQueueEntry;
use crate::session::SubmittedAdditionalContext;
use crate::session::TurnInput;
use crate::session::TurnInputQueue;
use crate::session::session::Session;
use crate::session::turn_context::TurnContext;
use codex_protocol::error::CodexErr;
use codex_protocol::error::Result as CodexResult;
use codex_protocol::items::FunctionCallOutputItem;
use codex_protocol::items::FunctionCallOutputKind;
use codex_protocol::items::TurnItem;
use codex_protocol::models::FunctionCallOutputBody;
use codex_protocol::models::ResponseItem;
use codex_protocol::openai_models::InputModality;
use codex_protocol::openai_models::ModelInfo;
use codex_protocol::protocol::AdditionalContextKind;
use codex_protocol::protocol::TurnAbortReason;
use codex_thread_store::PersistContext;
use codex_user_input::ResolvedUserInput;
use std::borrow::Cow;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use tracing::instrument;

/// Set ONLY when a turn is started by `maybe_start_turn_for_pending_work_with_sub_id`
/// for pending mailbox work, so that only the first opening-eligible Vellux card of a
/// true mailbox-wake turn receives `is_steer = false`. Explicit empty-input / context-only
/// `turn/start` requests never receive this marker, so appended mail always gets `is_steer = true`.
struct MailboxWakeOpeningEligible(AtomicBool);

pub(crate) fn grant_mailbox_wake_opening_eligibility(turn_context: &TurnContext) {
    turn_context
        .extension_data
        .insert(MailboxWakeOpeningEligible(AtomicBool::new(true)));
}

fn consume_mailbox_wake_opening_eligibility(turn_context: &TurnContext) -> bool {
    turn_context
        .extension_data
        .get::<MailboxWakeOpeningEligible>()
        .is_some_and(|flag| flag.0.swap(false, Ordering::SeqCst))
}

pub(crate) fn clear_mailbox_wake_opening_eligibility(turn_context: &TurnContext) {
    if let Some(flag) = turn_context
        .extension_data
        .get::<MailboxWakeOpeningEligible>()
    {
        flag.0.store(false, Ordering::SeqCst);
    }
}

/// RAII guard that requeues any unread communications still unrecorded if the turn worker
/// is forcibly aborted (e.g., during step capture or a slow synchronous `UserPromptSubmit` hook).
pub(crate) struct UnrecordedMailGuard {
    sess: Arc<Session>,
    pending: VecDeque<crate::PendingAgentMessage>,
}

impl UnrecordedMailGuard {
    pub(crate) fn from_entries(sess: &Arc<Session>, pending_input: &[InputQueueEntry]) -> Self {
        Self::from_slice_and_entries(sess, &[], pending_input)
    }

    fn from_slice_and_entries(
        sess: &Arc<Session>,
        initial_input: &[TurnInput],
        pending_input: &[InputQueueEntry],
    ) -> Self {
        let mut pending = VecDeque::new();
        if can_record_input(sess) {
            for item in initial_input {
                if let TurnInput::InterAgentCommunication(mail) = item
                    && let Some(unread) = mail.clone().into_requeueable_unread()
                {
                    pending.push_back(unread);
                }
            }
            for entry in pending_input {
                if let TurnInput::InterAgentCommunication(mail) = &entry.input
                    && let Some(unread) = mail.clone().into_requeueable_unread()
                {
                    pending.push_back(unread);
                }
            }
        }
        Self {
            sess: Arc::clone(sess),
            pending,
        }
    }

    fn mark_front_consumed(&mut self) {
        self.pending.pop_front();
    }
}

impl Drop for UnrecordedMailGuard {
    fn drop(&mut self) {
        if !self.pending.is_empty() {
            let items: Vec<_> = self.pending.drain(..).collect();
            self.sess.input_queue.requeue_unread_communications(items);
        }
    }
}

#[derive(Debug)]
pub(crate) struct RecordedInputs {
    pub(super) blocked: bool,
    pub(crate) deferred_mail_sequence: Option<u64>,
}

#[derive(Clone, Copy)]
pub(crate) enum Recording {
    Live(PersistContext),
    Interrupted,
}

impl TurnInputQueue {
    /// If the worker left its opening prompt, record it with the pending batch.
    /// Otherwise the finalizer still owns the queue, including any unread mail.
    pub(crate) async fn record_parked_input(
        &mut self,
        session: &Arc<Session>,
        context: &Arc<TurnContext>,
        abort_reason: Option<&TurnAbortReason>,
    ) -> CodexResult<()> {
        let Some(input) = context.take_initial_input() else {
            return Ok(());
        };
        run_hooks_and_record_input_entries(
            session,
            context,
            &context.capture_current_model_info(),
            Some(&input),
            &self.take(),
            if abort_reason == Some(&TurnAbortReason::Interrupted) {
                Recording::Interrupted
            } else {
                Recording::Live(PersistContext::Standard)
            },
        )
        .await?;
        Ok(())
    }

    /// Injection acknowledges queueing. After the task stops, save its mail
    /// before interruption or suspension discards the remaining input.
    pub(crate) async fn record_agent_mail(
        &mut self,
        session: &Arc<Session>,
        context: &TurnContext,
    ) {
        let model_info = context.capture_current_model_info();
        // Native deliveries can return to the mailbox after the turn ends.
        self.queued_steer = None;
        let local = self.items.extract_if(.., |entry| {
            !matches!(entry.input, TurnInput::InterAgentCommunication(_))
        });
        for entry in local {
            let TurnInput::ResponseItem(item) = entry.input else {
                continue;
            };
            if !matches!(item.item, ResponseItem::AgentMessage { .. }) {
                continue;
            }
            if let Some(additional_context) = entry.additional_context {
                record_delivered_additional_context(
                    session,
                    context,
                    &model_info,
                    &additional_context,
                )
                .await;
            }
            session
                .record_annotated_conversation_items(context, &model_info, vec![item])
                .await;
        }
    }
}

#[instrument(name = "run_hooks_and_record_inputs", level = "trace", skip_all)]
pub(crate) async fn run_hooks_and_record_input_entries(
    sess: &Arc<Session>,
    turn_context: &Arc<TurnContext>,
    model_info: &ModelInfo,
    initial_input: Option<&[TurnInput]>,
    pending_input: &[InputQueueEntry],
    recording: Recording,
) -> CodexResult<RecordedInputs> {
    Box::pin(run_hooks_and_record_input_entries_with_guard(
        sess,
        turn_context,
        model_info,
        initial_input,
        pending_input,
        recording,
        None,
    ))
    .await
}

#[instrument(name = "run_hooks_and_record_inputs_with_guard", level = "trace", skip_all)]
pub(crate) async fn run_hooks_and_record_input_entries_with_guard(
    sess: &Arc<Session>,
    turn_context: &Arc<TurnContext>,
    model_info: &ModelInfo,
    initial_input: Option<&[TurnInput]>,
    pending_input: &[InputQueueEntry],
    recording: Recording,
    external_guard: Option<&mut UnrecordedMailGuard>,
) -> CodexResult<RecordedInputs> {
    let mut owned_guard = if external_guard.is_none() {
        Some(UnrecordedMailGuard::from_slice_and_entries(
            sess,
            initial_input.unwrap_or_default(),
            pending_input,
        ))
    } else {
        None
    };
    let mail_guard = external_guard.or(owned_guard.as_mut());
    // Stop preserves explicit context without collecting more world state
    // or looking up audio metadata.
    let interrupted = matches!(recording, Recording::Interrupted);
    let persist_context = match recording {
        Recording::Live(context) => context,
        Recording::Interrupted => PersistContext::Standard,
    };
    if (!interrupted || matches!(initial_input, Some([])))
        && let Some(pending) = turn_context.extension_data.get::<PendingToolContext>()
        && can_record_input(sess)
    {
        let contexts = std::mem::take(&mut *pending.lock().await);
        for context in contexts {
            let input = WorldState::input_state(
                turn_context,
                model_info,
                &context,
                &sess.context_ids,
                /*extend*/ true,
            );
            sess.record_input_world_state(turn_context, model_info, input)
                .await;
        }
    }
    // A started turn owns one initial submission; consume its context exactly once.
    let initial_context = turn_context
        .extension_data
        .remove::<SubmittedAdditionalContext>();
    // An empty original submission can deliver context by itself; missing input
    // means its original submission is no longer available for delivery.
    if matches!(initial_input, Some([]))
        && let Some(context) = initial_context.as_deref()
        && can_record_input(sess)
    {
        record_delivered_additional_context(sess, turn_context, model_info, context).await;
        // A scheduled turn can get its entire prompt from additional context.
        // WorldState can truncate long values or skip unchanged ones. Save the
        // full prompt on each turn so clients can show it alongside the reply
        // when they reload the conversation.
        if let Some(source) = sess.services.extensions.context_only_input_source()
            && let Some(entry) = context.0.get(source)
            && entry.kind == AdditionalContextKind::Untrusted
        {
            let item = TurnItem::FunctionCallOutput(FunctionCallOutputItem {
                id: sess.context_ids.next_turn_item_id().to_string(),
                name: source.to_owned(),
                namespace: Some("agent".to_owned()),
                output: FunctionCallOutputBody::Text(entry.value.clone()),
                kind: Some(FunctionCallOutputKind::Automation),
                is_steer: false,
            });
            sess.emit_turn_item_started(turn_context, &item).await;
            sess.emit_turn_item_completed(turn_context, item).await;
            clear_mailbox_wake_opening_eligibility(turn_context);
        }
    }
    let initial_input = initial_input.unwrap_or_default();
    // A forced interrupt can drop the drained batch while a checkpoint is waiting.
    // Record hosted follow-ups and their injected corrections before that wait.
    let batch_hosted_mail = persist_context == PersistContext::SteeredUserInput
        && turn_context.config.multi_agent_v2.disable_native_tools
        && pending_input.iter().any(|entry| matches!(
            &entry.input,
            TurnInput::ResponseItem(item) if matches!(item.item, ResponseItem::AgentMessage { .. })
        ));
    let mut checkpoint_agent_mail = false;
    let mut deferred_mail_sequence = None;
    let mut blocked_input = false;
    let mut accepted_user_input = false;
    let mut input_error = None;
    let mut mail_guard = mail_guard;
    for input_item in recordable_inputs(
        sess,
        model_info,
        initial_input,
        pending_input,
        initial_context.as_deref(),
    ) {
        let (input_item, additional_context, _is_followup) = input_item?;
        let is_requeueable_mail = matches!(
            input_item.as_ref(),
            TurnInput::InterAgentCommunication(mail) if mail.is_requeueable_unread()
        );
        let hook_outcome =
            inspect_pending_input(sess, turn_context, &input_item, interrupted).await;
        let realtime_handoff_id = match input_item.as_ref() {
            TurnInput::UserInput { metadata, .. } => metadata.realtime_handoff_id,
            _ => None,
        };
        if hook_outcome.should_stop {
            if is_requeueable_mail
                && let Some(guard) = mail_guard.as_deref_mut()
            {
                guard.mark_front_consumed();
            }
            if let Some(id) = realtime_handoff_id {
                sess.reject_realtime_handoff(id).await;
            }
            blocked_input = true;
            record_additional_contexts(sess, turn_context, hook_outcome.additional_contexts).await;
        } else {
            if let Some(context) = additional_context {
                record_delivered_additional_context(sess, turn_context, model_info, context).await;
            } else if !interrupted {
                // Refresh the index even without a new client map.
                let input = turn_context
                    .extension_data
                    .get::<DeferredWorldState>()
                    .map(|state| state.index_state(turn_context, &sess.context_ids));
                sess.record_submission_context(turn_context, model_info, input)
                    .await;
            }
            if let TurnInput::InterAgentCommunication(mail) = input_item.as_ref()
                && let Some(epoch) = mail.channel_binding_epoch()
                && !crate::tools::handlers::vellux_tools::is_channel_binding_epoch_still_valid(
                    sess, epoch,
                )
            {
                if let Some(delivery_id) = mail.channel_delivery_id() {
                    crate::tools::handlers::vellux_tools::release_channel_stale_reservation(
                        sess,
                        delivery_id,
                        "channel binding epoch expired before turn recording",
                    );
                }
                if is_requeueable_mail
                    && let Some(guard) = mail_guard.as_deref_mut()
                {
                    guard.mark_front_consumed();
                }
                continue;
            }
            if batch_hosted_mail
                && let TurnInput::InterAgentCommunication(mail) = input_item.as_ref()
            {
                let vellux_card = mail.vellux_card().cloned();
                let channel_delivery_id = mail.channel_delivery_id().map(str::to_owned);
                // Hook & epoch checks passed; disarm unrecorded requeue before writing into
                // model history so a post-write rollout flush stall cannot duplicate model input.
                if is_requeueable_mail
                    && let Some(guard) = mail_guard.as_deref_mut()
                {
                    guard.mark_front_consumed();
                }
                sess.record_inter_agent_communication(turn_context, model_info, mail.clone())
                    .await;
                if let Some(delivery_id) = channel_delivery_id.as_deref() {
                    crate::tools::handlers::vellux_tools::mark_channel_delivery_consumed(
                        sess,
                        delivery_id,
                        &turn_context.sub_id,
                    );
                }
                if let Some(card) = vellux_card {
                    let is_steer = !(card.is_opening_prompt()
                        && consume_mailbox_wake_opening_eligibility(turn_context));
                    crate::tools::handlers::vellux_tools::emit_vellux_card_turn_item(
                        sess,
                        turn_context,
                        card,
                        is_steer,
                    )
                    .await;
                } else {
                    clear_mailbox_wake_opening_eligibility(turn_context);
                }
                record_additional_contexts(sess, turn_context, hook_outcome.additional_contexts)
                    .await;
                checkpoint_agent_mail = true;
                continue;
            }
            // Tool outputs retain their durability barrier, including in mixed input batches.
            let input_persist_context = if persist_context == PersistContext::SteeredUserInput
                && matches!(input_item.as_ref(), TurnInput::FunctionCallOutput { .. })
            {
                PersistContext::Standard
            } else {
                persist_context
            };
            let is_user_input = matches!(input_item.as_ref(), TurnInput::UserInput { content, .. } if !content.is_empty());
            let is_deferred_mail = persist_context == PersistContext::Standard
                && turn_context.config.multi_agent_v2.disable_native_tools
                && matches!(
                    input_item.as_ref(),
                    TurnInput::ResponseItem(item) if item.metadata.is_none()
                        && super::inject::plaintext_agent_messages([&item.item]).is_some()
                );
            let is_native_inter_agent_mail = matches!(
                input_item.as_ref(),
                TurnInput::InterAgentCommunication(mail) if mail.vellux_card().is_none()
            );
            let vellux_card = match input_item.as_ref() {
                TurnInput::InterAgentCommunication(mail) => mail.vellux_card().cloned(),
                _ => None,
            };
            let channel_delivery_id = match input_item.as_ref() {
                TurnInput::InterAgentCommunication(mail) => {
                    mail.channel_delivery_id().map(str::to_owned)
                }
                _ => None,
            };
            let is_opening_tool_prompt = matches!(
                input_item.as_ref(),
                TurnInput::FunctionCallOutput {
                    is_steer: false,
                    kind: Some(kind),
                    ..
                } if kind.is_prompt()
            );
            // Hook & epoch checks passed; disarm unrecorded requeue before writing into
            // model history so a post-write rollout flush stall cannot duplicate model input.
            if is_requeueable_mail
                && let Some(guard) = mail_guard.as_deref_mut()
            {
                guard.mark_front_consumed();
            }
            match record_pending_input(
                sess,
                turn_context,
                model_info,
                input_item.into_owned(),
                hook_outcome.additional_contexts,
                input_persist_context,
            )
            .await
            {
                Ok(sequence) => {
                    if let Some(delivery_id) = channel_delivery_id.as_deref() {
                        crate::tools::handlers::vellux_tools::mark_channel_delivery_consumed(
                            sess,
                            delivery_id,
                            &turn_context.sub_id,
                        );
                    }
                    if is_user_input || is_opening_tool_prompt || is_native_inter_agent_mail {
                        clear_mailbox_wake_opening_eligibility(turn_context);
                    }
                    if let Some(card) = vellux_card {
                        let is_steer = !(card.is_opening_prompt()
                            && consume_mailbox_wake_opening_eligibility(turn_context));
                        crate::tools::handlers::vellux_tools::emit_vellux_card_turn_item(
                            sess,
                            turn_context,
                            card,
                            is_steer,
                        )
                        .await;
                    }
                    if is_deferred_mail {
                        deferred_mail_sequence = sequence;
                    }
                    accepted_user_input |= is_user_input;
                }
                Err(error) => {
                    // The batch has left the queue. Persist its unrelated siblings before failing.
                    input_error.get_or_insert(error);
                }
            }
        }
    }
    if checkpoint_agent_mail {
        sess.ensure_rollout_materialized(persist_context).await;
    }
    // The batch has left the input queue. Persist every accepted item before the
    // optional lookup can suspend this task long enough for an interrupt to abort it.
    if !interrupted && (!initial_input.is_empty() || !pending_input.is_empty()) {
        super::file_audio::resolve_pending(sess).await;
    }
    if let Some(error) = input_error {
        sess.conversation.stop_for_history_recovery().await;
        return Err(CodexErr::Io(error));
    }
    Ok(RecordedInputs {
        blocked: blocked_input && !accepted_user_input,
        deferred_mail_sequence,
    })
}

/// Returns the history sequence for an injected response item.
pub(super) async fn record_pending_input(
    sess: &Arc<Session>,
    turn_context: &Arc<TurnContext>,
    model_info: &ModelInfo,
    pending_input: TurnInput,
    additional_contexts: Vec<codex_hooks::HookContext>,
    persist_context: PersistContext,
) -> std::io::Result<Option<u64>> {
    let mut response_item_sequence = None;
    match pending_input {
        TurnInput::UserInput {
            content,
            client_id,
            metadata,
        } => {
            sess.record_user_prompt_and_emit_turn_item(
                turn_context.as_ref(),
                model_info,
                content.as_slice(),
                client_id,
                metadata,
                persist_context,
            )
            .await?;
        }
        // Raw steers can imitate any context wrapper and have no verified source.
        TurnInput::ResponseItem(item) => {
            response_item_sequence = Some(
                sess.record_input_item(turn_context, model_info, item, InputOrigin::UNKNOWN)
                    .await?,
            );
        }
        TurnInput::FunctionCallOutput {
            item,
            kind,
            is_steer,
        } => {
            sess.record_input_item(turn_context, model_info, item.clone(), InputOrigin::UNKNOWN)
                .await?;
            if let ResponseItem::FunctionCallOutput {
                id: Some(id),
                name: Some(name),
                namespace,
                output,
                ..
            } = item.item
            {
                let item = TurnItem::FunctionCallOutput(FunctionCallOutputItem {
                    id: id.to_string(),
                    name,
                    namespace,
                    output: output.body,
                    kind,
                    is_steer,
                });
                sess.emit_turn_item_started(turn_context, &item).await;
                sess.emit_turn_item_completed(turn_context, item).await;
            }
            sess.ensure_rollout_materialized(persist_context).await;
        }
        TurnInput::InterAgentCommunication(communication) => {
            sess.record_inter_agent_communication(turn_context, model_info, communication)
                .await;
            sess.ensure_rollout_materialized(persist_context).await;
        }
    }
    record_additional_contexts(sess, turn_context, additional_contexts).await;
    Ok(response_item_sequence)
}

pub(crate) async fn record_delivered_additional_context(
    sess: &Session,
    turn_context: &TurnContext,
    model_info: &ModelInfo,
    context: &SubmittedAdditionalContext,
) {
    let input = WorldState::input_state(
        turn_context,
        model_info,
        context,
        &sess.context_ids,
        /*extend*/ false,
    );
    sess.record_submission_context(turn_context, model_info, Some(input))
        .await;
}

pub(super) type PendingToolContext = tokio::sync::Mutex<Vec<SubmittedAdditionalContext>>;

/// Yields usable input with its context in order, then reports unsupported audio after valid siblings can be recorded.
fn recordable_inputs<'a>(
    sess: &Session,
    model_info: &ModelInfo,
    initial_input: &'a [TurnInput],
    pending_input: &'a [InputQueueEntry],
    initial_context: Option<&'a SubmittedAdditionalContext>,
) -> impl Iterator<
    Item = CodexResult<(
        Cow<'a, TurnInput>,
        Option<&'a SubmittedAdditionalContext>,
        bool,
    )>,
> {
    let input = initial_input
        .iter()
        .enumerate()
        .map(move |(index, item)| (item, initial_context.filter(|_| index == 0), false))
        .chain(pending_input.iter().map(|entry| {
            let (item, context) = entry.input_and_context();
            (item, context, !entry.is_initial_submission)
        }));
    let rejected_audio = !model_info.input_modalities.contains(&InputModality::Audio)
        && input
            .clone()
            .any(|(item, ..)| turn_input_has_uploaded_audio_file(item));
    let can_record = can_record_input(sess);
    input
        .filter_map(move |(item, context, is_followup)| {
            if !can_record {
                return None;
            }
            let mut item = Cow::Borrowed(item);
            if rejected_audio
                && turn_input_has_uploaded_audio_file(&item)
                && let TurnInput::UserInput { content, .. } = item.to_mut()
            {
                content.retain(|part| !part.is_uploaded_audio_file());
                if content.is_empty() {
                    return None;
                }
            }
            Some(Ok((item, context, is_followup)))
        })
        .chain(rejected_audio.then(|| Err(unsupported_uploaded_audio_error())))
}

fn can_record_input(sess: &Session) -> bool {
    // Only finalized evidence may enter reusable Guardian history.
    sess.services
        .thread_extension_data
        .get::<crate::guardian::PendingReviewContext>()
        .is_none()
}

pub(super) fn turn_input_has_uploaded_audio_file(input: &TurnInput) -> bool {
    matches!(input, TurnInput::UserInput { content, .. } if content.iter().any(ResolvedUserInput::is_uploaded_audio_file))
}

pub(super) fn unsupported_uploaded_audio_error() -> CodexErr {
    CodexErr::UnsupportedOperation(
        "The selected model does not support uploaded audio. Choose an audio-capable model or remove the attachment.".to_string(),
    )
}

#[cfg(test)]
mod mailbox_wake_opening_tests {
    use super::*;

    #[test]
    fn explicit_empty_turn_without_mailbox_grant_never_promotes_mail_to_opening() {
        let data = codex_extension_api::ExtensionData::new("turn-1".to_string());
        assert!(data.get::<MailboxWakeOpeningEligible>().is_none());

        data.insert(MailboxWakeOpeningEligible(AtomicBool::new(true)));
        let flag = data
            .get::<MailboxWakeOpeningEligible>()
            .expect("flag inserted");
        assert!(flag.0.swap(false, Ordering::SeqCst));
        assert!(!flag.0.swap(false, Ordering::SeqCst));
    }
}
