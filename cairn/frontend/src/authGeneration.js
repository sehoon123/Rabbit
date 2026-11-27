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
