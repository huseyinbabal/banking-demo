package com.bank.notification.messaging;

/** Bir işin sonucunu bildiren olay. */
interface FinishedEvent<N> {

  /** Alanlar tek tek geçerli olup birlikte tutarsızsa {@link IllegalArgumentException} atar. */
  N toNotification();
}
