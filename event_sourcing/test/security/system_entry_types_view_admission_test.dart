// Whether a library-generated event reaches a view is decided by the
// projection's own interest filter, not by anything on the entry type. A
// projection that does not opt in sees none of them; one that opts in sees
// them. Nothing in the substrate makes an event unviewable — an audit view is
// a legitimate consumer of exactly these events.
import 'package:event_sourcing/event_sourcing.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:sembast/sembast_memory.dart';

const Source _source = Source(
  hopId: 'mobile-device',
  identifier: 'install-view-admission-test',
  softwareVersion: 'pkg@0.0.1',
);

AggregateProjectionSpec _spec({required bool includeSystemEvents}) =>
    AggregateProjectionSpec(
      viewName: 'audit',
      interest: SubscriptionFilter(includeSystemEvents: includeSystemEvents),
      tombstoneEventTypes: const <String>{},
    );

Future<List<Map<String, dynamic>>> _bootAndRead({
  required bool includeSystemEvents,
}) async {
  final db = await newDatabaseFactoryMemory().openDatabase(
    'view-admission-$includeSystemEvents.db',
  );
  final backend = SembastBackend(database: db);
  try {
    final bundle = await bootstrapEventStore(
      storage: ApplicationSuppliedStorage(
        backend,
        SembastSecurityContextStore(backend: backend),
      ),
      source: _source,
      entryTypes: const <EntryTypeDefinition>[],
      destinations: const <Destination>[],
      projections: ProjectionRegistry()
        ..register(_spec(includeSystemEvents: includeSystemEvents)),
    );
    // Bootstrap itself emits library-generated events (lib-version boot,
    // entry-type registry snapshot), so no user append is needed.
    return await backend.findViewRows(bundle.eventStore.copyIdOf('audit'));
  } finally {
    await backend.close();
  }
}

void main() {
  group('library-generated events reach a view only when it opts in', () {
    // Verifies: EVS-PRD-event-log/F
    // the exclude half: a filter that does not opt in sees no
    //   library-generated event.
    test(
      'a projection that does not opt in materializes none of them',
      () async {
        final rows = await _bootAndRead(includeSystemEvents: false);
        expect(rows, isEmpty);
      },
    );

    // A projection that opts in and folds the boot's own events needs its
    // copy to catch up with them first (EVS-DEV-view-convergence); that
    // scenario belongs with the catch-up tests, not here.

    // The reserved id set is what a filter discriminates on, so its size is a
    // deliberate decision rather than an incidental one. A change here means a
    // library-generated entry type was added; confirm it belongs in the set
    // that filters gate.
    test('the reserved id set is the discriminator and has 22 members', () {
      expect(kReservedSystemEntryTypeIds, hasLength(22));
    });

    test('reserved ids are registered so a filter can resolve them', () {
      final byId = {for (final d in kSystemEntryTypes) d.id: d};
      for (final id in <String>['ingest-audit']) {
        expect(byId.containsKey(id), isTrue, reason: '$id must be registered');
        expect(byId[id]!.registeredVersion, const EntryTypeVersion(1, 0));
      }
    });
  });
}
