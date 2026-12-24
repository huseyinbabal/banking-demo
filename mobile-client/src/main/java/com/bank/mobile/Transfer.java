package com.bank.mobile;

import java.util.UUID;

/** Cevaptan uygulamanın okuduğu alanlar. Sözleşmeler de yalnızca bunları yazar. */
public record Transfer(UUID transferId, Status status) {}
