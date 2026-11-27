export function createAuthGenerationController(onConfirmationChange = () => {}) {
  let actorId = null;
  let generation = 0;
  let transitioning = false;
  let confirmation = null;

  const capture = () => ({ actorId, generation });
  const isCurrent = (snapshot) => Boolean(
    snapshot
    && !transitioning
    && snapshot.actorId === actorId
    && snapshot.generation === generation
  );

  const cancelConfirmation = () => {
    if (!confirmation) return false;
    const current = confirmation;
    confirmation = null;
    onConfirmationChange(null);
    current.resolve(false);
    return true;
  };

  const admitActor = (nextActorId) => {
    if (transitioning) return null;
    cancelConfirmation();
    generation += 1;
    actorId = nextActorId;
    return capture();
  };

  const expire = (snapshot) => {
    if (!isCurrent(snapshot)) return false;
    cancelConfirmation();
    generation += 1;
    actorId = null;
    return true;
  };

  const beginLogout = () => {
    if (transitioning) return null;
    cancelConfirmation();
    generation += 1;
    transitioning = true;
    return capture();
  };

  const completeLogout = (ticket, succeeded) => {
    if (
      !transitioning
      || !ticket
      || ticket.actorId !== actorId
      || ticket.generation !== generation
    ) {
      return false;
    }
    if (succeeded) actorId = null;
    transitioning = false;
    return true;
  };

  const confirm = (options) => {
    if (transitioning || actorId === null) return Promise.resolve(false);
    return new Promise((resolve) => {
      cancelConfirmation();
      confirmation = { options: options || {}, origin: capture(), resolve };
      onConfirmationChange(confirmation);
    });
  };

  const resolveConfirmation = (result) => {
    if (!confirmation) return false;
    const current = confirmation;
    confirmation = null;
    onConfirmationChange(null);
    const accepted = Boolean(result) && isCurrent(current.origin);
    current.resolve(accepted);
    return accepted;
  };

  return {
    admitActor,
    beginLogout,
    cancelConfirmation,
    canAdmitActor: () => !transitioning,
    capture,
    completeLogout,
    confirm,
    expire,
    isCurrent,
    resolveConfirmation,
  };
}

export function createAuthProbeController(authController, requestCurrentUser) {
  let inFlight = null;

  const load = () => {
    if (inFlight) return inFlight;
    const origin = authController.capture();
    let request;
    request = (async () => {
      try {
        const user = await requestCurrentUser();
        if (!authController.isCurrent(origin) || !authController.admitActor(user.id)) {
          return { accepted: false, user: null };
        }
        return { accepted: true, user };
      } catch (error) {
        if (!authController.isCurrent(origin) || !authController.admitActor(null)) {
          return { accepted: false, user: null, error };
        }
        return { accepted: true, user: null, error };
      } finally {
        if (inFlight === request) inFlight = null;
      }
    })();
    inFlight = request;
    return request;
  };

  const loadAfterAuthMutation = async () => {
    if (inFlight) await inFlight;
    return load();
  };

  return { load, loadAfterAuthMutation };
}

export async function executeAuthFencedDelete(
  authController,
  snapshot,
  { actorId, projectId, send, discard, onCurrentSuccess, onCurrentError },
) {
  if (snapshot?.actorId !== actorId || !authController.isCurrent(snapshot)) return false;
  try {
    await send();
    discard(actorId, projectId);
    if (!authController.isCurrent(snapshot)) return false;
    await onCurrentSuccess();
    return true;
  } catch (error) {
    if (authController.isCurrent(snapshot)) await onCurrentError(error);
    return false;
  }
}
