import { committedResumeAncestorsFromSummary } from '../../shared/session.js';
import { forgetChatGroupMember } from '../chat-groups.js';
import { logInfo, logWarn } from '../logger.js';
import { setChatsBlocked } from './blocked-chats.js';
import { forgetOwnSent } from './input.js';
import { forgetSession, notifyChanged } from './recorder.js';
import { withSessionRemoval } from './removal.js';
import { retireDesktopOpening } from './start-input.js';
import { deleteSession, getSessionOrNullIfMissing } from './store.js';
import { setChatsTrusted } from './trusted-chats.js';

/**
 * Deletes a local session record and clears all associated permissions, live
 * conversation mappings, own-sent buffers, and chat-group memberships.
 */
export async function removeLocalSession(id: string, options: { notify?: boolean } = {}): Promise<boolean> {
  const removed = await withSessionRemoval(id, async () => {
    const summary = await getSessionOrNullIfMissing(id);
    if (!summary) return false;
    // Trust is permission. Revoke it durably before any other deletion side effect; otherwise
    // a failed disk commit could leave this chat both trusted and newly unblocked, with its row
    // already gone and no user control left to repair that authority.
    if (summary.conversationId) {
      await setChatsTrusted([
        summary.conversationId,
        ...committedResumeAncestorsFromSummary(summary, summary.conversationId)
      ], false);
    }
    // An unbound desktop chat's opening can recreate the local reservation on startup.
    // Retire it under the outbox's claim/Send queue before deleting the history.
    if (summary.origin?.kind === 'desktop' && !summary.conversationId) await retireDesktopOpening(id);
    // Detach first. The recorder maps live ChatGPT conversations to session ids, so
    // deleting the folder underneath a live one left it appending to a session that no
    // longer existed — the events went to a resurrected half-session with no summary.
    // Forgetting the mapping makes the next observation open a fresh session instead.
    const detached = forgetSession(id);
    // Release first. The current resumed row is also the only UI handle for a Block on one of
    // its committed predecessors, so deleting the row must clear that whole policy lineage.
    // Otherwise a hidden source block survives with no remaining row that can release it.
    if (summary.conversationId) {
      setChatsBlocked([
        summary.conversationId,
        ...committedResumeAncestorsFromSummary(summary, summary.conversationId)
      ], false);
    }
    // The app's record of its latest automatic message goes first, saved before the chat is (#2074):
    // that text can be the person's own words, and a crash in between must not leave it behind.
    await forgetOwnSent([...new Set([...(summary.conversationId ? [summary.conversationId] : []), ...(summary.chatIds ?? [])])])
      .catch((error: Error) => logWarn(`session ${id}: its own-sent record could not be removed (${error.message})`));
    await deleteSession(id);
    // A deleted chat leaves its group too; the group itself stays.
    await forgetChatGroupMember(id);
    logInfo(
      detached.length > 0
        ? `session ${id} deleted; ${detached.length} live conversation(s) will start a new session`
        : `session ${id} deleted`
    );
    return true;
  });
  if (removed && options.notify) notifyChanged(id);
  return removed;
}
