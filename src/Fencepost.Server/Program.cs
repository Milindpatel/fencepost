using Fencepost.Server;

var app = await FencepostApp.BuildAsync(args);
await app.RunAsync();
