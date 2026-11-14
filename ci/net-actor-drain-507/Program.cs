// Carrier-only entrypoint: run real source mailbox tests, not a generated guest.
ActorMailboxBoundsSelfTest.Run();
Console.WriteLine("NET_NATIVE_AOT_MAILBOX_HOST_ONLY=PASS");
