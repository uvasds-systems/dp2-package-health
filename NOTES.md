  What to do about it
  1. Before accepting any invites, all three of you should go to Settings → Notifications
     and turn off Automatically watch repositories. This removes most of the volume.
  2. Accept the invites in bulk instead of clicking each email:
  gh api /user/repository_invitations --paginate -q '.[].id' \
    | xargs -I{} gh api -X PATCH /user/repository_invitations/{}
  3. If any of you already accepted with auto-watch on, unwatch in bulk with gh api -X
     DELETE /repos/OWNER/REPO/subscription for each repo.
  4. Add an email filter on notifications@github.com with the repo-name pattern.
